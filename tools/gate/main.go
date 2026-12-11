// Command gate runs the AI Gateway protocol gates.
//
// Usage:
//
//	go run ./tools/gate
//
// Optional environment:
//
//	GATE_BASE   git ref used as the buf breaking baseline (default: main)
//
// Every check is also runnable by hand; this command exists so CI has one exit
// code and one place where the bootstrap case (a baseline that predates the
// protos) is handled explicitly instead of being papered over.
package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "\ngate: FAIL: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("\ngate: all checks passed")
}

func run() error {
	root, err := moduleRoot()
	if err != nil {
		return err
	}
	steps := []struct {
		name string
		run  func(string) error
	}{
		{"regenerate (proto -> pb.go, zero diff)", regenerate},
		{"buf lint", func(root string) error {
			return runCmd(root, "buf", "lint")
		}},
		{"buf breaking (no field/type removals)", breaking},
		{"proto layout (single copy under api/)", protoLayout},
		{"go build ./...", func(root string) error {
			return runCmd(root, "go", "build", "./...")
		}},
		{"go test ./...", func(root string) error {
			return runCmd(root, "go", "test", "./...")
		}},
	}
	for _, step := range steps {
		fmt.Printf("==> %s\n", step.name)
		if err := step.run(root); err != nil {
			return fmt.Errorf("%s: %w", step.name, err)
		}
		fmt.Println("    ok")
	}
	return nil
}

// regenerate proves the committed .pb.go files match the .proto sources.
func regenerate(root string) error {
	if err := runCmd(root, "go", "generate", "./api/..."); err != nil {
		return err
	}
	// Unstaged edits to generated files mean the worktree is out of sync.
	if err := runCmd(root, "git", "diff", "--exit-code", "--", "api/aigw/v1/*.pb.go"); err != nil {
		return fmt.Errorf("api/aigw/v1 differs from the committed/staged tree; " +
			"run `go generate ./api/...` and stage the proto together with its .pb.go " +
			"(this check assumes a clean or staged tree, as in CI)")
	}
	// A fresh checkout with an untracked generated file must also fail. Only
	// *.pb.go counts: tests, goldens and fixtures live in the same directory.
	untracked, err := output(root, "git", "ls-files", "--others", "--exclude-standard", "--", "api/aigw/v1/*.pb.go")
	if err != nil {
		return err
	}
	if strings.TrimSpace(untracked) != "" {
		return fmt.Errorf("untracked generated files:\n%s", strings.TrimSpace(untracked))
	}
	return nil
}

// breaking rejects removed messages/fields and changed field numbers or types.
//
// The check needs a baseline that already contains the protos. When it does
// not (first introduction of api/aigw/v1), there is nothing to compare
// against; say so loudly instead of reporting a green check that did not run.
func breaking(root string) error {
	base := os.Getenv("GATE_BASE")
	if base == "" {
		base = "main"
	}
	ref, err := resolveRef(root, base)
	if err != nil {
		return fmt.Errorf("baseline %q not found: %w", base, err)
	}
	ok, err := gitHasFile(root, ref, "api/aigw/v1/config.proto")
	if err != nil {
		return err
	}
	if !ok {
		fmt.Printf("    note: baseline %q has no api/aigw/v1 protos yet; breaking check is armed but has nothing to compare against\n", base)
		return nil
	}
	return runCmd(root, "buf", "breaking", "--against", ".git#ref="+ref)
}

// protoLayout enforces that the repository has exactly one proto tree, under
// api/, and that every proto is tracked (no stray second copy).
func protoLayout(root string) error {
	tracked, err := output(root, "git", "ls-files", "*.proto")
	if err != nil {
		return err
	}
	files := nonEmptyLines(tracked)
	if len(files) == 0 {
		return fmt.Errorf("no tracked .proto files")
	}
	for _, file := range files {
		if !strings.HasPrefix(file, "api/") {
			return fmt.Errorf("proto outside api/: %s", file)
		}
	}
	untracked, err := output(root, "git", "ls-files", "--others", "--exclude-standard", "*.proto")
	if err != nil {
		return err
	}
	if strings.TrimSpace(untracked) != "" {
		return fmt.Errorf("untracked protos (second copy?):\n%s", strings.TrimSpace(untracked))
	}
	return nil
}

func resolveRef(root, base string) (string, error) {
	for _, candidate := range []string{base, "origin/" + base} {
		if out, err := output(root, "git", "rev-parse", "--verify", "--quiet", candidate+"^{commit}"); err == nil {
			if ref := strings.TrimSpace(out); ref != "" {
				return ref, nil
			}
		}
	}
	return "", fmt.Errorf("neither %q nor %q resolves to a commit", base, "origin/"+base)
}

func gitHasFile(root, ref, path string) (bool, error) {
	cmd := exec.Command("git", "cat-file", "-e", ref+":"+path)
	cmd.Dir = root
	return cmd.Run() == nil, nil
}

func moduleRoot() (string, error) {
	out, err := exec.Command("go", "env", "GOMOD").Output()
	if err != nil {
		return "", fmt.Errorf("go env GOMOD: %w", err)
	}
	gomod := strings.TrimSpace(string(out))
	if gomod == "" || gomod == os.DevNull {
		return "", fmt.Errorf("not inside a Go module")
	}
	return filepath.Dir(gomod), nil
}

func runCmd(root, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir = root
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return nil
}

func output(root, name string, args ...string) (string, error) {
	cmd := exec.Command(name, args...)
	cmd.Dir = root
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return buf.String(), err
}

func nonEmptyLines(s string) []string {
	var out []string
	for _, line := range strings.Split(s, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			out = append(out, line)
		}
	}
	return out
}
