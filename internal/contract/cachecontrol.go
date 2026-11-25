package contract

import (
	"strings"
)

func StrongMatch(raw, target string) bool {
	for _, part := range entityTags(raw) {
		if part == "*" || part == target {
			return true
		}
	}
	return false
}
func entityTags(raw string) []string {
	tags := make([]string, 0, 2)
	for raw != "" {
		raw = strings.TrimLeft(raw, " \t")
		start := 0
		if strings.HasPrefix(raw, "W/") {
			start = 2
		}
		if start < len(raw) && raw[start] == '"' {
			end := strings.IndexByte(raw[start+1:], '"')
			if end < 0 {
				break
			}
			end += start + 2
			tags = append(tags, raw[:end])
			tail := strings.TrimLeft(raw[end:], " \t")
			if !strings.HasPrefix(tail, ",") {
				break
			}
			raw = tail[1:]
			continue
		}
		part, rest, _ := strings.Cut(raw, ",")
		if strings.TrimSpace(part) == "*" {
			tags = append(tags, "*")
		}
		raw = rest
	}
	return tags
}
