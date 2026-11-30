package gofakes3

import (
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
		"X-Amz-Tagging":                       false,
		"X-Amz-Meta-Copy-Source":              false,
		"Content-Type":                        false,
	} {
		if got := isCopyHeader(key); got != want {
			t.Errorf("isCopyHeader(%q) = %v, want %v", key, got, want)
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
