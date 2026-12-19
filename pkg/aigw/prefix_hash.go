package aigw

import (
	"encoding/json"
	"hash/fnv"
	"strings"
)

const defaultPrefixHashBytes = 512

// ExtractPromptPrefixHash computes a deterministic 64-bit FNV-1a hash of the
// stable leading prompt prefix (system/instructions + leading message content)
// so KV-cache affinity load balancing routes multi-turn conversations and
// shared-system-prompt traffic to the same GPU inference replica.
func ExtractPromptPrefixHash(body []byte, maxBytes int) uint64 {
	if len(body) == 0 {
		return 0
	}
	if maxBytes <= 0 {
		maxBytes = defaultPrefixHashBytes
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		return 0
	}

	var sb strings.Builder
	writeChunk := func(s string) bool {
		s = strings.TrimSpace(s)
		if s == "" {
			return sb.Len() >= maxBytes
		}
		rem := maxBytes - sb.Len()
		if rem <= 0 {
			return true
		}
		if len(s) > rem {
			s = s[:rem]
		}
		sb.WriteString(s)
		sb.WriteByte('\n')
		return sb.Len() >= maxBytes
	}

	var walk func(v any) bool
	walk = func(v any) bool {
		switch x := v.(type) {
		case string:
			return writeChunk(x)
		case []any:
			for _, elem := range x {
				if walk(elem) {
					return true
				}
			}
		case map[string]any:
			if c, ok := x["content"]; ok {
				if walk(c) {
					return true
				}
			}
			if tx, ok := x["text"]; ok {
				if walk(tx) {
					return true
				}
			}
			if parts, ok := x["parts"]; ok {
				if walk(parts) {
					return true
				}
			}
		}
		return false
	}

	for _, key := range []string{"system", "systemInstruction", "instructions", "messages", "input", "contents", "prompt"} {
		if v, ok := obj[key]; ok {
			if walk(v) {
				break
			}
		}
	}

	prefix := strings.TrimSpace(sb.String())
	if prefix == "" {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(prefix))
	sum := h.Sum64()
	if sum == 0 {
		return 1
	}
	return sum
}
