// Command gen regenerates the AI Gateway protobuf code.
//
// It exists so the repository has exactly one generation entry point, no
// matter which directory the caller is in:
//
//	go generate ./api/...
//
// buf resolves `out: .` in buf.gen.yaml against its working directory, so this
// command locates the module root and runs buf from there. Everything else
// (lint, breaking checks) stays a separate, explicit command.
package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "gen:", err)
		os.Exit(1)
	}
}

func run() error {
	root, err := moduleRoot()
	if err != nil {
		return err
	}
	buf, err := exec.LookPath("buf")
	if err != nil {
		return fmt.Errorf("buf not found in PATH; install the pinned version: go install github.com/bufbuild/buf/cmd/buf@v1.76.0")
	}
	cmd := exec.Command(buf, "generate")
	cmd.Dir = root
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("buf generate: %w", err)
	}

	// protoc-gen-go emits doc comments in a form that gofmt rewrites. Without
	// this step a gofmt-clean committed tree always shows a diff after
	// regeneration, which would make the "zero diff" gate useless.
	format := exec.Command("go", "fmt", "./api/...")
	format.Dir = root
	format.Stdout = os.Stdout
	format.Stderr = os.Stderr
	if err := format.Run(); err != nil {
		return fmt.Errorf("go fmt ./api/...: %w", err)
	}
	return nil
}

func moduleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found above %s", dir)
		}
		dir = parent
	}
}
