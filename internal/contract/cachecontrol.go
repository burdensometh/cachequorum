package contract

import (
	"sort"
	"strconv"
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

// GenerationFromETag decodes the CacheQuorum generation embedded in an entity
// tag produced by Artifact.ETag ("cq-<generation>-<sha256>"). It returns false
// for tags that do not use the CacheQuorum shape.
func GenerationFromETag(tag string) (uint64, bool) {
	tag = strings.TrimPrefix(strings.TrimSpace(tag), "W/")
	tag = strings.Trim(tag, `"`)
	rest, ok := strings.CutPrefix(tag, "cq-")
	if !ok {
		return 0, false
	}
	genText, _, ok := strings.Cut(rest, "-")
	if !ok {
		return 0, false
	}
	generation, err := strconv.ParseUint(genText, 10, 64)
	if err != nil || generation == 0 {
		return 0, false
	}
	return generation, true
}

// ConditionalGenerations returns the distinct CacheQuorum generations named by
// the If-Match and If-None-Match header values, in ascending order.
func ConditionalGenerations(headers ...string) []uint64 {
	seen := make(map[uint64]struct{})
	var generations []uint64
	for _, raw := range headers {
		for _, tag := range entityTags(raw) {
			generation, ok := GenerationFromETag(tag)
			if !ok {
				continue
			}
			if _, dup := seen[generation]; dup {
				continue
			}
			seen[generation] = struct{}{}
			generations = append(generations, generation)
		}
	}
	sort.Slice(generations, func(i, j int) bool { return generations[i] < generations[j] })
	return generations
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
