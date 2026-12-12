package aiconv

func stopFromChat(s string) string {
	switch s {
	case "length":
		return "length"
	case "tool_calls", "function_call":
		return "tool"
	case "content_filter", "sensitive":
		return "filter"
	case "":
		return ""
	default:
		return "stop"
	}
}

func stopToChat(s string) string {
	switch s {
	case "length":
		return "length"
	case "tool":
		return "tool_calls"
	case "filter":
		return "content_filter"
	default:
		return "stop"
	}
}

func stopFromAnthropic(s string) string {
	switch s {
	case "max_tokens", "model_context_window_exceeded", "length":
		return "length"
	case "tool_use", "tool_calls", "function_call":
		return "tool"
	case "refusal", "content_filter":
		return "filter"
	case "":
		return ""
	default:
		return "stop"
	}
}

func stopToAnthropic(s string) string {
	switch s {
	case "length":
		return "max_tokens"
	case "tool":
		return "tool_use"
	case "filter":
		return "refusal"
	default:
		return "end_turn"
	}
}

func stopFromGemini(s string) string {
	switch s {
	case "MAX_TOKENS":
		return "length"
	case "STOP", "FINISH_REASON_UNSPECIFIED", "OTHER", "":
		return "stop"
	case "MALFORMED_FUNCTION_CALL", "UNEXPECTED_TOOL_CALL":
		return "stop"
	default:
		return "filter"
	}
}

func stopToGemini(s string) string {
	switch s {
	case "length":
		return "MAX_TOKENS"
	case "filter":
		return "SAFETY"
	default:
		return "STOP"
	}
}

func stopFromOllama(s string) string {
	switch s {
	case "length":
		return "length"
	case "":
		return ""
	default:
		return "stop"
	}
}

func stopToOllama(s string) string {
	if s == "length" {
		return "length"
	}
	return "stop"
}

func responsesStop(status, reason string) string {
	if status == "incomplete" || status == "failed" {
		switch reason {
		case "max_output_tokens":
			return "length"
		case "content_filter", "refusal":
			return "filter"
		}
	}
	return "stop"
}

func withToolStop(stop string, parts []Part) string {
	if stop == "length" || stop == "filter" {
		return stop
	}
	if hasCalls(parts) {
		return "tool"
	}
	if stop == "" {
		return "stop"
	}
	return stop
}
