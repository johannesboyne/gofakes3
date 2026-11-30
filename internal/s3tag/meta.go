package s3tag

import "strings"

// MetaKey is the canonical metadata key that holds the URL-encoded tags of an
// object ("k1=v1&k2=v2").
const MetaKey = "X-Amz-Tagging"

// Get returns the URL-encoded tags stored in meta. Metadata keys may not keep
// canonical casing in custom backends, so any case spelling is accepted.
func Get(meta map[string]string) string {
	if tags, ok := meta[MetaKey]; ok {
		return tags
	}
	for k, v := range meta {
		if strings.EqualFold(k, MetaKey) {
			return v
		}
	}
	return ""
}

// Set returns a copy of meta whose only tagging entry is MetaKey set to tags.
func Set(meta map[string]string, tags string) map[string]string {
	out := make(map[string]string, len(meta)+1)
	for k, v := range meta {
		if !strings.EqualFold(k, MetaKey) {
			out[k] = v
		}
	}
	out[MetaKey] = tags
	return out
}
