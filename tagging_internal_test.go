package gofakes3

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestValidTagText(t *testing.T) {
	const astral = "\U00010400" // a letter outside the Basic Multilingual Plane

	for _, tc := range []struct {
		name     string
		text     string
		min, max int
		want     bool
	}{
		{"empty value", "", 0, 256, true},
		{"empty key", "", 1, 128, false},
		{"punctuation", "+-=._:/@", 1, 128, true},
		{"letters, numbers and spaces", "Abc 123 äöü 標籤 ٤٢", 1, 128, true},
		{"no-break space", "a\u00a0b", 1, 128, true},
		{"line separator", "a\u2028b", 1, 128, true},
		{"ampersand", "a&b", 1, 128, false},
		{"exclamation mark", "a!b", 1, 128, false},
		{"comma", "a,b", 1, 128, false},
		{"semicolon", "a;b", 1, 128, false},
		{"percent", "a%b", 1, 128, false},
		{"newline", "a\nb", 1, 128, false},
		{"tab", "a\tb", 1, 128, false},
		{"NUL", "a\x00b", 1, 128, false},
		{"DEL", "a\x7fb", 1, 128, false},
		{"emoji", "\U0001F600", 1, 128, false},
		{"invalid UTF-8", "a\xffb", 1, 128, false},
		{"lone surrogate in UTF-8", "\xed\xa0\x80", 1, 128, false},
		{"at the limit", strings.Repeat("k", 128), 1, 128, true},
		{"above the limit", strings.Repeat("k", 129), 1, 128, false},
		{"two bytes are one unit", strings.Repeat("é", 128), 1, 128, true},
		{"three bytes are one unit", strings.Repeat("標", 128), 1, 128, true},
		{"surrogate pairs at the limit", strings.Repeat(astral, 64), 1, 128, true},
		{"surrogate pairs above the limit", strings.Repeat(astral, 65), 1, 128, false},
		{"a surrogate pair across the limit", strings.Repeat("k", 127) + astral, 1, 128, false},
		{"value of surrogate pairs at the limit", strings.Repeat(astral, 128), 0, 256, true},
		{"value of surrogate pairs above the limit", strings.Repeat(astral, 129), 0, 256, false},
	} {
		if got := validTagText(tc.text, tc.min, tc.max); got != tc.want {
			t.Errorf("%s: validTagText(%q, %d, %d) = %v, want %v", tc.name, tc.text, tc.min, tc.max, got, tc.want)
		}
	}
}

func TestValidateTags(t *testing.T) {
	ten := make([]Tag, 10)
	for i := range ten {
		ten[i] = Tag{Key: strings.Repeat(string(rune('a'+i)), 128), Value: strings.Repeat("v", 256)}
	}

	for _, tc := range []struct {
		name  string
		tags  []Tag
		valid bool
	}{
		{"none", nil, true},
		{"ten of the greatest length", ten, true},
		{"eleven", append(append([]Tag{}, ten...), Tag{Key: "k", Value: "v"}), false},
		{"empty value", []Tag{{Key: "k"}}, true},
		{"empty key", []Tag{{Value: "v"}}, false},
		{"character in the key", []Tag{{Key: "a&b", Value: "v"}}, false},
		{"character in the value", []Tag{{Key: "k", Value: "a&b"}}, false},
		{"reserved prefix", []Tag{{Key: "aws:k", Value: "v"}}, false},
		{"reserved prefix in mixed case", []Tag{{Key: "AwS:k", Value: "v"}}, false},
		{"prefix in the value", []Tag{{Key: "k", Value: "aws:v"}}, true},
		{"duplicate key", []Tag{{Key: "k", Value: "1"}, {Key: "k", Value: "2"}}, false},
		{"keys that differ in case", []Tag{{Key: "k", Value: "1"}, {Key: "K", Value: "2"}}, true},
	} {
		err := validateTags(tc.tags)
		if tc.valid && err != nil {
			t.Errorf("%s: %v", tc.name, err)
		} else if !tc.valid && !HasErrorCode(err, ErrInvalidTag) {
			t.Errorf("%s: expected InvalidTag, got %v", tc.name, err)
		}
	}
}

func TestMetadataSizeLeavesTagsOut(t *testing.T) {
	meta := map[string]string{"X-Amz-Meta-Key": "value"}
	want := metadataSize(meta)
	if want != len("X-Amz-Meta-Key")+len("value") {
		t.Fatalf("got %d", want)
	}

	for _, key := range []string{"X-Amz-Tagging", "x-amz-tagging", "X-AMZ-TAGGING"} {
		meta := map[string]string{"X-Amz-Meta-Key": "value", key: strings.Repeat("k=v&", 1000)}
		if got := metadataSize(meta); got != want {
			t.Errorf("with the tags in %s: got %d, want %d", key, got, want)
		}
	}

	// Headers that merely start like the tagging header are metadata.
	meta["X-Amz-Tagging-Directive"] = "REPLACE"
	if got := metadataSize(meta); got != want+len("X-Amz-Tagging-Directive")+len("REPLACE") {
		t.Errorf("with a directive: got %d", got)
	}
}

func TestMetadataHeadersLimitLeavesTagsOut(t *testing.T) {
	tags := strings.Repeat("v", 3*DefaultMetadataSizeLimit)

	_, err := metadataHeaders(http.Header{"X-Amz-Tagging": {"k=" + tags}}, time.Unix(0, 0), DefaultMetadataSizeLimit)
	if err != nil {
		t.Fatalf("tags above the metadata size limit: %v", err)
	}
	_, err = metadataHeaders(http.Header{"X-Amz-Meta-Key": {tags}}, time.Unix(0, 0), DefaultMetadataSizeLimit)
	if !HasErrorCode(err, ErrMetadataTooLarge) {
		t.Fatalf("metadata above the limit: expected MetadataTooLarge, got %v", err)
	}
}

func TestWriteMetadataHeadersTaggingKeyCase(t *testing.T) {
	for _, key := range []string{"X-Amz-Tagging", "x-amz-tagging", "X-AMZ-TAGGING"} {
		h := http.Header{}
		writeMetadataHeaders(h, map[string]string{key: "a=1&b=2", "X-Amz-Meta-Key": "value", "Content-Type": "text/plain"})

		want := http.Header{
			"X-Amz-Tagging-Count": {"2"},
			"x-amz-meta-key":      {"value"},
			"Content-Type":        {"text/plain"},
		}
		if !reflect.DeepEqual(h, want) {
			t.Errorf("with the tags in %s: got %v, want %v", key, h, want)
		}
	}

	h := http.Header{}
	writeMetadataHeaders(h, map[string]string{"x-amz-tagging": ""})
	if len(h) != 0 {
		t.Errorf("without tags: got %v", h)
	}

	// With the key in two spellings, the tags are those under the canonical
	// one, as for GetObjectTagging, and neither of the two is written out.
	for _, tc := range []struct {
		meta map[string]string
		want http.Header
	}{
		{map[string]string{"X-Amz-Tagging": "", "x-amz-tagging": "a=1"}, http.Header{}},
		{map[string]string{"X-Amz-Tagging": "a=1&b=2", "x-amz-tagging": ""}, http.Header{"X-Amz-Tagging-Count": {"2"}}},
		{map[string]string{"X-Amz-Tagging": "a=1", "x-amz-tagging": "b=2&c=3", "X-AMZ-TAGGING": "d=4"}, http.Header{"X-Amz-Tagging-Count": {"1"}}},
	} {
		// The order in which a map is walked changes from one time to the next.
		for i := 0; i < 20; i++ {
			h := http.Header{}
			writeMetadataHeaders(h, tc.meta)
			if !reflect.DeepEqual(h, tc.want) {
				t.Fatalf("with %v: got %v, want %v", tc.meta, h, tc.want)
			}
		}
	}
}

// Cache-Control, Content-Language and Expires are kept as metadata, like the
// other headers that describe the contents of an object.
func TestMetadataHeadersKept(t *testing.T) {
	meta, err := metadataHeaders(http.Header{
		"Cache-Control":       {"max-age=60"},
		"Content-Disposition": {"attachment"},
		"Content-Encoding":    {"gzip"},
		"Content-Language":    {"de"},
		"Content-Type":        {"text/plain"},
		"Expires":             {"Wed, 02 Jan 2030 03:04:05 GMT"},
		"X-Amz-Meta-Key":      {"value"},
		"Content-Length":      {"5"},
		"Authorization":       {"secret"},
		"If-None-Match":       {"*"},
	}, time.Unix(0, 0), DefaultMetadataSizeLimit)
	if err != nil {
		t.Fatal(err)
	}

	want := map[string]string{
		"Cache-Control":       "max-age=60",
		"Content-Disposition": "attachment",
		"Content-Encoding":    "gzip",
		"Content-Language":    "de",
		"Content-Type":        "text/plain",
		"Expires":             "Wed, 02 Jan 2030 03:04:05 GMT",
		"X-Amz-Meta-Key":      "value",
		"Last-Modified":       "Thu, 01 Jan 1970 00:00:00 GMT",
	}
	if !reflect.DeepEqual(meta, want) {
		t.Fatalf("got %v, want %v", meta, want)
	}
}

func TestTaggingValue(t *testing.T) {
	for _, tc := range []struct {
		meta map[string]string
		want string
	}{
		{nil, ""},
		{map[string]string{"X-Amz-Meta-Key": "value"}, ""},
		{map[string]string{"X-Amz-Tagging": "a=1"}, "a=1"},
		{map[string]string{"x-amz-tagging": "a=1"}, "a=1"},
		{map[string]string{"X-AMZ-TAGGING": "a=1"}, "a=1"},
		{map[string]string{"X-Amz-Tagging": "a=1", "x-amz-tagging": "b=2"}, "a=1"},
		{map[string]string{"X-Amz-Tagging-Directive": "a=1"}, ""},
	} {
		if got := taggingValue(tc.meta); got != tc.want {
			t.Errorf("taggingValue(%v) = %q, want %q", tc.meta, got, tc.want)
		}
	}
}

func TestCopyDirective(t *testing.T) {
	const name = "X-Amz-Tagging-Directive"

	for _, tc := range []struct {
		value   string
		replace bool
		valid   bool
	}{
		{"", false, true},
		{"COPY", false, true},
		{"copy", false, true},
		{"REPLACE", true, true},
		{"Replace", true, true},
		{"REPLACE ", false, false},
		{"MERGE", false, false},
		{"COPY,REPLACE", false, false},
	} {
		h := http.Header{}
		if tc.value != "" {
			h.Set(name, tc.value)
		}
		replace, err := copyDirective(h, name, "Unknown tagging directive")
		if tc.valid {
			if err != nil || replace != tc.replace {
				t.Errorf("%q: got %v and %v, want %v", tc.value, replace, err, tc.replace)
			}
			continue
		}

		invalid, ok := err.(*ErrorInvalidArgumentResponse)
		if !ok || invalid.Code != ErrInvalidArgument || invalid.ArgumentName != "x-amz-tagging-directive" || invalid.ArgumentValue != tc.value {
			t.Errorf("%q: expected InvalidArgument for x-amz-tagging-directive, got %#v", tc.value, err)
		}
	}
}

func TestIsCopyHeader(t *testing.T) {
	for key, want := range map[string]bool{
		"X-Amz-Copy-Source":                   true,
		"X-Amz-Copy-Source-If-Match":          true,
		"X-Amz-Copy-Source-If-Modified-Since": true,
		"X-Amz-Tagging-Directive":             true,
		"X-Amz-Metadata-Directive":            true,
		"X-Amz-Checksum-Algorithm":            true,
		"X-Amz-Checksum-Sha256":               false,
		"X-Amz-Tagging":                       false,
		"X-Amz-Meta-Copy-Source":              false,
		"Content-Type":                        false,
	} {
		if got := isCopyHeader(key); got != want {
			t.Errorf("isCopyHeader(%q) = %v, want %v", key, got, want)
		}
	}
}

func TestCopyChecksumHeader(t *testing.T) {
	for _, tc := range []struct {
		algorithm string
		want      string
		valid     bool
	}{
		{"", "", true},
		{"CRC32", "X-Amz-Checksum-Crc32", true},
		{"CRC32C", "X-Amz-Checksum-Crc32c", true},
		{"CRC64NVME", "X-Amz-Checksum-Crc64nvme", true},
		{"SHA1", "X-Amz-Checksum-Sha1", true},
		{"SHA256", "X-Amz-Checksum-Sha256", true},
		{"sha256", "X-Amz-Checksum-Sha256", true},
		{"MD5", "", false},
		{"SHA512", "", false},
		{"Algorithm", "", false},
	} {
		h := http.Header{}
		if tc.algorithm != "" {
			h.Set("X-Amz-Checksum-Algorithm", tc.algorithm)
		}
		got, err := copyChecksumHeader(h)
		if tc.valid {
			if err != nil || got != tc.want {
				t.Errorf("%q: got %q and %v, want %q", tc.algorithm, got, err, tc.want)
			}
			// The key is the one that a PUT stores a checksum of that kind under.
			if got != "" && (got != http.CanonicalHeaderKey(got) || NewChecksumHash(got) == nil) {
				t.Errorf("%q: %q is not the key of a checksum", tc.algorithm, got)
			}
			continue
		}
		if !HasErrorCode(err, ErrInvalidArgument) {
			t.Errorf("%q: expected InvalidArgument, got %q and %v", tc.algorithm, got, err)
		}
	}
}

func TestNewChecksumHash(t *testing.T) {
	for name, size := range map[string]int{
		"x-amz-checksum-crc32":     4,
		"X-Amz-Checksum-Crc32c":    4,
		"X-AMZ-CHECKSUM-CRC64NVME": 8,
		"x-amz-checksum-sha1":      20,
		"X-Amz-Checksum-Sha256":    32,
	} {
		if h := NewChecksumHash(name); h == nil || h.Size() != size {
			t.Errorf("NewChecksumHash(%q): got %v, want a hash of %d bytes", name, h, size)
		}
	}
	for _, name := range []string{"", "sha256", "x-amz-checksum-md5", "x-amz-checksum-algorithm", "X-Amz-Checksum-Type"} {
		if h := NewChecksumHash(name); h != nil {
			t.Errorf("NewChecksumHash(%q) is not nil", name)
		}
	}
}

func TestCopyMetadata(t *testing.T) {
	request := map[string]string{
		"X-Amz-Copy-Source":          "bucket/key",
		"X-Amz-Copy-Source-If-Match": `"etag"`,
		"X-Amz-Tagging-Directive":    "REPLACE",
		"X-Amz-Metadata-Directive":   "REPLACE",
		"X-Amz-Checksum-Algorithm":   "SHA256",
		"X-Amz-Tagging":              "request=1",
		"X-Amz-Meta-Both":            "request",
		"X-Amz-Meta-Request":         "request",
		"Cache-Control":              "max-age=60",
		"Last-Modified":              "now",
	}
	source := map[string]string{
		"x-amz-tagging":                "source=1",
		"X-Amz-Meta-Both":              "source",
		"X-Amz-Meta-Source":            "source",
		"X-Amz-Acl":                    "private",
		"X-Amz-Copy-Source":            "stored/by-an-older-version",
		"X-Amz-Checksum-Crc32":         "crc32",
		"X-Amz-Checksum-Type":          "FULL_OBJECT",
		"X-Amz-Sdk-Checksum-Algorithm": "CRC32",
		"Content-Type":                 "text/plain",
		"Last-Modified":                "then",
	}
	snapshot := func(m map[string]string) map[string]string {
		out := make(map[string]string, len(m))
		for k, v := range m {
			out[k] = v
		}
		return out
	}
	requestBefore, sourceBefore := snapshot(request), snapshot(source)

	for _, tc := range []struct {
		name                                      string
		replaceTags, replaceMeta, replaceChecksum bool
		want                                      map[string]string
	}{
		{"COPY", false, false, false, map[string]string{
			"X-Amz-Tagging": "source=1", "X-Amz-Meta-Both": "request", "X-Amz-Meta-Request": "request", "X-Amz-Meta-Source": "source",
			"Cache-Control": "max-age=60", "Content-Type": "text/plain", "Last-Modified": "now",
			"X-Amz-Checksum-Crc32": "crc32", "X-Amz-Checksum-Type": "FULL_OBJECT", "X-Amz-Sdk-Checksum-Algorithm": "CRC32",
		}},
		{"REPLACE of the tags", true, false, false, map[string]string{
			"X-Amz-Tagging": "request=1", "X-Amz-Meta-Both": "request", "X-Amz-Meta-Request": "request", "X-Amz-Meta-Source": "source",
			"Cache-Control": "max-age=60", "Content-Type": "text/plain", "Last-Modified": "now",
			"X-Amz-Checksum-Crc32": "crc32", "X-Amz-Checksum-Type": "FULL_OBJECT", "X-Amz-Sdk-Checksum-Algorithm": "CRC32",
		}},
		{"REPLACE of the metadata", false, true, false, map[string]string{
			"X-Amz-Tagging": "source=1", "X-Amz-Meta-Both": "request", "X-Amz-Meta-Request": "request",
			"Cache-Control": "max-age=60", "Last-Modified": "now",
			"X-Amz-Checksum-Crc32": "crc32", "X-Amz-Checksum-Type": "FULL_OBJECT", "X-Amz-Sdk-Checksum-Algorithm": "CRC32",
		}},
		{"another checksum", false, false, true, map[string]string{
			"X-Amz-Tagging": "source=1", "X-Amz-Meta-Both": "request", "X-Amz-Meta-Request": "request", "X-Amz-Meta-Source": "source",
			"Cache-Control": "max-age=60", "Content-Type": "text/plain", "Last-Modified": "now",
		}},
		{"REPLACE of both and another checksum", true, true, true, map[string]string{
			"X-Amz-Tagging": "request=1", "X-Amz-Meta-Both": "request", "X-Amz-Meta-Request": "request",
			"Cache-Control": "max-age=60", "Last-Modified": "now",
		}},
	} {
		got := copyMetadata(request, source, tc.replaceTags, tc.replaceMeta, tc.replaceChecksum)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s:\ngot  %v\nwant %v", tc.name, got, tc.want)
		}
	}
	if !reflect.DeepEqual(request, requestBefore) || !reflect.DeepEqual(source, sourceBefore) {
		t.Fatal("copyMetadata changed the metadata it was given")
	}

	// The tags are set, empty if need be.
	for _, replaceTags := range []bool{false, true} {
		got := copyMetadata(map[string]string{}, map[string]string{}, replaceTags, false, false)
		if value, ok := got["X-Amz-Tagging"]; !ok || value != "" {
			t.Errorf("without tags, replace %v: got %v", replaceTags, got)
		}
	}
}

// Without versions, an object is its own null version and has no other.
func TestTaggingVersionID(t *testing.T) {
	versioned := &GoFakeS3{versioned: struct{ VersionedBackend }{}}
	for _, versionID := range []VersionID{"", "null", "3/VERSION"} {
		if got, err := versioned.taggingVersionID(versionID); err != nil || got != versionID {
			t.Errorf("with versions, %q: got %q and %v", versionID, got, err)
		}
		if got := versioned.unversionedNull(versionID); got != versionID {
			t.Errorf("with versions, %q is looked up as %q", versionID, got)
		}
	}

	unversioned := &GoFakeS3{}
	for _, versionID := range []VersionID{"", "null"} {
		if got, err := unversioned.taggingVersionID(versionID); err != nil || got != "" {
			t.Errorf("without versions, %q: got %q and %v", versionID, got, err)
		}
		if got := unversioned.unversionedNull(versionID); got != "" {
			t.Errorf("without versions, %q is looked up as %q", versionID, got)
		}
	}
	if _, err := unversioned.taggingVersionID("3/VERSION"); !HasErrorCode(err, ErrNotImplemented) {
		t.Errorf("without versions, a version: expected NotImplemented, got %v", err)
	}
	if got := unversioned.unversionedNull("3/VERSION"); got != "3/VERSION" {
		t.Errorf("without versions, a version is looked up as %q", got)
	}
}

// A WriteConditions that is nil holds, as it does where it is not checked.
func TestNilWriteConditions(t *testing.T) {
	var c *WriteConditions
	if c.NeedsETag() {
		t.Error("nil conditions need an ETag")
	}
	for _, exists := range []bool{false, true} {
		if err := c.Check(exists, `"etag"`); err != nil {
			t.Errorf("nil conditions on a destination that exists %v: %v", exists, err)
		}
	}
}

func TestParseTaggingXML(t *testing.T) {
	for _, tc := range []struct {
		name  string
		body  string
		want  []Tag
		valid bool
	}{
		{"empty TagSet", `<Tagging><TagSet/></Tagging>`, []Tag{}, true},
		{"tags", `<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>b</Key><Value></Value></Tag></TagSet></Tagging>`, []Tag{{Key: "a", Value: "1"}, {Key: "b"}}, true},
		{"declaration and namespace", `<?xml version="1.0" encoding="UTF-8"?>` + "\n" + `<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet/></Tagging>` + "\n", []Tag{}, true},
		{"comments around the document", `<!-- before --><Tagging><TagSet/></Tagging><!-- after -->`, []Tag{}, true},
		{"white space around the document", " \n\t<Tagging><TagSet/></Tagging>\r\n ", []Tag{}, true},

		{"nothing", ``, nil, false},
		{"white space alone", " \n", nil, false},
		{"no TagSet", `<Tagging/>`, nil, false},
		{"no Value", `<Tagging><TagSet><Tag><Key>k</Key></Tag></TagSet></Tagging>`, nil, false},
		{"no Key", `<Tagging><TagSet><Tag><Value>v</Value></Tag></TagSet></Tagging>`, nil, false},
		{"other root element", `<TagSet/>`, nil, false},
		{"truncated", `<Tagging><TagSet>`, nil, false},
		{"broken element after the document", `<Tagging><TagSet/></Tagging><broken`, nil, false},
		{"closing tag after the document", `<Tagging><TagSet/></Tagging></Tagging>`, nil, false},
		{"element after the document", `<Tagging><TagSet/></Tagging><More/>`, nil, false},
		{"second document", `<Tagging><TagSet/></Tagging><Tagging><TagSet/></Tagging>`, nil, false},
		{"text after the document", `<Tagging><TagSet/></Tagging>more`, nil, false},
		{"text before the document", `more<Tagging><TagSet/></Tagging>`, nil, false},
		{"processing instruction after the document", `<Tagging><TagSet/></Tagging><?more?>`, nil, false},
	} {
		got, err := parseTaggingXML([]byte(tc.body))
		if tc.valid {
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Errorf("%s: got %v and %v, want %v", tc.name, got, err, tc.want)
			}
		} else if !HasErrorCode(err, ErrMalformedXML) {
			t.Errorf("%s: expected MalformedXML, got %v and %v", tc.name, got, err)
		}
	}
}

func TestVerifyChecksumHeaders(t *testing.T) {
	body := []byte("hello world")
	sum := func(name string, data []byte) string {
		h := newChecksumHash(name)
		h.Write(data)
		return base64.StdEncoding.EncodeToString(h.Sum(nil))
	}

	valid := http.Header{}
	for _, name := range checksumHeaders {
		// Every kind on its own, announced and not.
		for _, announced := range []bool{false, true} {
			h := http.Header{}
			h.Set(name, sum(name, body))
			if announced {
				h.Set("X-Amz-Sdk-Checksum-Algorithm", strings.ToUpper(strings.TrimPrefix(name, "x-amz-checksum-")))
			}
			if err := verifyChecksumHeaders(h, "", body); err != nil {
				t.Errorf("%s, announced %v: %v", name, announced, err)
			}
		}
		valid.Set(name, sum(name, body))

		h := http.Header{}
		h.Set(name, sum(name, []byte("another body")))
		if err := verifyChecksumHeaders(h, "", body); !HasErrorCode(err, ErrBadDigest) {
			t.Errorf("%s of another body: expected BadDigest, got %v", name, err)
		}
	}
	// All of them at once.
	if err := verifyChecksumHeaders(valid, "", body); err != nil {
		t.Errorf("every checksum: %v", err)
	}
	if err := verifyChecksumHeaders(http.Header{}, "", body); err != nil {
		t.Errorf("no checksum: %v", err)
	}

	for _, tc := range []struct {
		name   string
		header http.Header
		code   ErrorCode
	}{
		{"announced and missing", http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}}, ErrInvalidDigest},
		{"announced and empty", http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"CRC32"}, "X-Amz-Checksum-Crc32": {""}}, ErrInvalidDigest},
		{"another kind than announced", http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"SHA1"}, "X-Amz-Checksum-Crc32": {sum("x-amz-checksum-crc32", body)}}, ErrInvalidDigest},
		{"unknown algorithm", http.Header{"X-Amz-Sdk-Checksum-Algorithm": {"MD5"}}, ErrInvalidArgument},
		{"not base64", http.Header{"X-Amz-Checksum-Sha256": {"not base64!"}}, ErrInvalidDigest},
		{"invalid base64 suffix", http.Header{"X-Amz-Checksum-Crc32": {sum("x-amz-checksum-crc32", body) + "!"}}, ErrInvalidDigest},
		{"of another length", http.Header{"X-Amz-Checksum-Sha256": {sum("x-amz-checksum-sha1", body)}}, ErrInvalidDigest},
		{"empty", http.Header{"X-Amz-Checksum-Sha256": {""}}, ErrInvalidDigest},
		{"twice", http.Header{"X-Amz-Checksum-Crc32": {sum("x-amz-checksum-crc32", body), sum("x-amz-checksum-crc32", body)}}, ErrInvalidDigest},
	} {
		if err := verifyChecksumHeaders(tc.header, "", body); !HasErrorCode(err, tc.code) {
			t.Errorf("%s: expected %s, got %v", tc.name, tc.code, err)
		}
	}
}

func TestTaggingErrorStatus(t *testing.T) {
	for code, status := range map[ErrorCode]int{
		ErrMethodNotAllowed: http.StatusMethodNotAllowed,
		ErrOperationAborted: http.StatusConflict,
		ErrInvalidTag:       http.StatusBadRequest,
		ErrNoSuchTagSet:     http.StatusNotFound,
		ErrNoSuchVersion:    http.StatusNotFound,
	} {
		if got := code.Status(); got != status {
			t.Errorf("%s: got status %d, want %d", code, got, status)
		}
	}

	const message = "A conflicting conditional operation is currently in progress against this resource. Please try again."
	if got := ErrOperationAborted.Message(); got != message {
		t.Errorf("message of OperationAborted: got %q", got)
	}
}

// The elements S3 requires in the body of PutObjectTagging are told apart
// from empty ones.
func TestReadTaggingBody(t *testing.T) {
	g := &GoFakeS3{integrityCheck: true}

	for _, tc := range []struct {
		name string
		body string
		want []Tag
		code ErrorCode
	}{
		{"no TagSet", `<Tagging/>`, nil, ErrMalformedXML},
		{"empty TagSet", `<Tagging><TagSet/></Tagging>`, []Tag{}, ""},
		{"no Value", `<Tagging><TagSet><Tag><Key>k</Key></Tag></TagSet></Tagging>`, nil, ErrMalformedXML},
		{"no Key", `<Tagging><TagSet><Tag><Value>v</Value></Tag></TagSet></Tagging>`, nil, ErrMalformedXML},
		{"empty Value", `<Tagging><TagSet><Tag><Key>k</Key><Value></Value></Tag></TagSet></Tagging>`, []Tag{{Key: "k"}}, ""},
		{"two tags", `<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>b</Key><Value>2</Value></Tag></TagSet></Tagging>`, []Tag{{Key: "a", Value: "1"}, {Key: "b", Value: "2"}}, ""},
		{"other root element", `<TagSet/>`, nil, ErrMalformedXML},
		{"unknown child in TagSet", `<Tagging><TagSet><Tga><Key>k</Key><Value>v</Value></Tga></TagSet></Tagging>`, nil, ErrMalformedXML},
		{"unknown child in Tag", `<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value><Extra/></Tag></TagSet></Tagging>`, nil, ErrMalformedXML},
		{"unknown child in Tagging", `<Tagging><TagSet/><Other/></Tagging>`, nil, ErrMalformedXML},
		{"nested element in Value", `<Tagging><TagSet><Tag><Key>k</Key><Value><Nested/></Value></Tag></TagSet></Tagging>`, nil, ErrMalformedXML},
		{"duplicate TagSet", `<Tagging><TagSet/><TagSet/></Tagging>`, nil, ErrMalformedXML},
		{"no body", ``, nil, ErrMalformedXML},
	} {
		r := httptest.NewRequest(http.MethodPut, "/bucket/object?tagging", strings.NewReader(tc.body))
		got, err := g.readTaggingBody(r)
		if tc.code != "" {
			if !HasErrorCode(err, tc.code) {
				t.Errorf("%s: expected %s, got %v", tc.name, tc.code, err)
			}
			continue
		}
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v and %v, want %v", tc.name, got, err, tc.want)
		}
	}
}

func TestReadTaggingBodyChunkedTrailer(t *testing.T) {
	g := &GoFakeS3{integrityCheck: true}
	xmlBody := `<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>`
	h := newChecksumHash("x-amz-checksum-crc32")
	h.Write([]byte(xmlBody))
	goodSum := base64.StdEncoding.EncodeToString(h.Sum(nil))

	chunked := func(trailerSum string) *http.Request {
		payload := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n", len(xmlBody), xmlBody, trailerSum)
		r := httptest.NewRequest(http.MethodPut, "/bucket/object?tagging", strings.NewReader(payload))
		r.Header.Set("X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
		r.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
		r.Header.Set("X-Amz-Sdk-Checksum-Algorithm", "CRC32")
		return r
	}

	got, err := g.readTaggingBody(chunked(goodSum))
	if err != nil {
		t.Fatalf("valid chunked tagging failed: %v", err)
	}
	if !reflect.DeepEqual(got, []Tag{{Key: "k", Value: "v"}}) {
		t.Fatalf("got %v, want k=v", got)
	}

	if _, err := g.readTaggingBody(chunked("AAAAAA==")); !HasErrorCode(err, ErrBadDigest) {
		t.Fatalf("bad chunked trailer: expected BadDigest, got %v", err)
	}

	// Declared checksum trailer omitted from chunked stream must fail.
	missingPayload := fmt.Sprintf("%x\r\n%s\r\n0\r\n\r\n", len(xmlBody), xmlBody)
	missingReq := httptest.NewRequest(http.MethodPut, "/bucket/object?tagging", strings.NewReader(missingPayload))
	missingReq.Header.Set("X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
	missingReq.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
	missingReq.Header.Set("X-Amz-Sdk-Checksum-Algorithm", "CRC32")
	if _, err := g.readTaggingBody(missingReq); !HasErrorCode(err, ErrBadDigest) {
		t.Fatalf("missing chunked trailer: expected BadDigest, got %v", err)
	}
}

func TestWriteMetadataHeadersIgnoresSpoofedTaggingCount(t *testing.T) {
	h := http.Header{}
	writeMetadataHeaders(h, map[string]string{
		"X-Amz-Tagging-Count": "7",
		"X-Amz-Meta-Foo":      "bar",
	})
	if got := h.Get("x-amz-tagging-count"); got != "" {
		t.Fatalf("expected spoofed x-amz-tagging-count to be omitted, got %q", got)
	}
	if got := h["x-amz-meta-foo"]; len(got) != 1 || got[0] != "bar" {
		t.Fatalf("expected lowercase user metadata, got %v", h)
	}
}
