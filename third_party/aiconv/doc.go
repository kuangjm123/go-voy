// Package aiconv converts chat requests and replies among five wire APIs:
// OpenAI Chat Completions, OpenAI Responses, Anthropic Messages, Google
// Gemini generateContent, and Ollama /api/chat plus /api/generate.
//
// Every conversion decodes the source into one intermediate turn or reply,
// then encodes that into the target. A body that is already in the target
// protocol is returned unchanged once it parses, so fields only that
// protocol carries stay put. A field the intermediate form has no place
// for is left out when the protocol changes.
//
// The package does not send HTTP, choose a model, or run tools.
package aiconv
