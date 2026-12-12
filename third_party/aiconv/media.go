package aiconv

import (
	"encoding/base64"
	"strings"
)

func splitDataURL(s string) (media, b64 string, ok bool) {
	if !strings.HasPrefix(s, "data:") {
		return "", "", false
	}
	meta, data, found := strings.Cut(s[len("data:"):], ",")
	if !found || data == "" {
		return "", "", false
	}
	media, _, _ = strings.Cut(meta, ";")
	return media, data, true
}

func dataURL(media, b64, url string) string {
	if b64 == "" {
		return url
	}
	if media == "" {
		media = "application/octet-stream"
	}
	return "data:" + media + ";base64," + b64
}

func sniffImage(b64 string) string {
	raw, err := base64.StdEncoding.DecodeString(b64Prefix(b64))
	if err != nil || len(raw) < 4 {
		return "image/png"
	}
	switch {
	case raw[0] == 0x89 && raw[1] == 'P':
		return "image/png"
	case raw[0] == 0xff && raw[1] == 0xd8:
		return "image/jpeg"
	case string(raw[:4]) == "GIF8":
		return "image/gif"
	case string(raw[:4]) == "RIFF":
		return "image/webp"
	default:
		return "image/png"
	}
}

func b64Prefix(s string) string {
	if len(s) > 64 {
		s = s[:64]
	}
	if m := len(s) % 4; m != 0 {
		s = s[:len(s)-m]
	}
	return s
}

func chatDetail(d string) string {
	switch strings.ToLower(strings.TrimSpace(d)) {
	case "low", "high", "auto":
		return strings.ToLower(strings.TrimSpace(d))
	case "original":
		return "high"
	default:
		return ""
	}
}

func responsesDetail(d string) string {
	switch strings.ToLower(strings.TrimSpace(d)) {
	case "low", "high", "auto", "original":
		return strings.ToLower(strings.TrimSpace(d))
	default:
		return "auto"
	}
}

func imagePartFromURL(url, detail string) Part {
	p := Part{Kind: Image, URL: url, Detail: detail}
	if media, data, ok := splitDataURL(url); ok {
		p.MediaType = mediaOr(media, "image/png")
		p.Data = data
		p.URL = ""
	}
	return p
}

func chatImage(p Part) map[string]any {
	img := map[string]any{"url": dataURL(mediaOr(p.MediaType, "image/png"), p.Data, p.URL)}
	if d := chatDetail(p.Detail); d != "" {
		img["detail"] = d
	}
	return map[string]any{"type": "image_url", "image_url": img}
}

func toolImageNote(n int) string {
	if n == 1 {
		return "[The tool returned an image; it follows in the next message.]"
	}
	return strings.TrimSpace(strings.ReplaceAll(
		"[The tool returned N images; they follow in the next message.]",
		"N", itoa(n),
	))
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [16]byte
	i := len(b)
	neg := n < 0
	if neg {
		n = -n
	}
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
