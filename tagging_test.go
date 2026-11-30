package gofakes3_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/spf13/afero"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3afero"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
)

// tagging builds a tag set from key/value pairs.
func tagging(kv ...string) *s3types.Tagging {
	tags := &s3types.Tagging{TagSet: []s3types.Tag{}}
	for i := 0; i+1 < len(kv); i += 2 {
		tags.TagSet = append(tags.TagSet, s3types.Tag{Key: aws.String(kv[i]), Value: aws.String(kv[i+1])})
	}
	return tags
}

// getTags returns the tags of a version of key in the default bucket, and the
// version ID that GetObjectTagging reports. version may be empty.
func getTags(ts *testServer, key, version string) (map[string]string, string, error) {
	in := &s3.GetObjectTaggingInput{Bucket: aws.String(defaultBucket), Key: aws.String(key)}
	if version != "" {
		in.VersionId = aws.String(version)
	}
	out, err := ts.s3Client().GetObjectTagging(context.TODO(), in)
	if err != nil {
		return nil, "", err
	}
	got := map[string]string{}
	for _, tag := range out.TagSet {
		got[aws.ToString(tag.Key)] = aws.ToString(tag.Value)
	}
	return got, aws.ToString(out.VersionId), nil
}

// assertTags checks the tags GetObjectTagging returns for key.
func assertTags(t *testing.T, ts *testServer, key string, want map[string]string) {
	t.Helper()
	assertVersionTags(t, ts, key, "", want)
}

// assertVersionTags checks the tags GetObjectTagging returns for a version of key.
func assertVersionTags(t *testing.T, ts *testServer, key, version string, want map[string]string) {
	t.Helper()
	got, _, err := getTags(ts, key, version)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tags of %q version %q: got %v, want %v", key, version, got, want)
	}
}

// httpStatus returns the HTTP status of the response behind an SDK error.
func httpStatus(err error) int {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}

// assertErrorStatus checks the S3 error code and the HTTP status of an SDK error.
func assertErrorStatus(t *testing.T, what string, err error, code gofakes3.ErrorCode, status int) {
	t.Helper()
	if !hasErrorCode(err, code) || httpStatus(err) != status {
		t.Fatalf("%s: expected %d %s, got %v", what, status, code, err)
	}
}

// noRetry keeps the SDK from sending a request again after a 5xx response.
func noRetry(o *s3.Options) { o.RetryMaxAttempts = 1 }

// rawRequest sends a request as it is. The SDK only sends well-formed ones.
// target is the path and the query, which is not parsed on the way.
func rawRequest(t *testing.T, ts *testServer, method, target, body string, header map[string]string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, ts.server.URL+target, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	res, err := httpClient().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	out, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	return res, string(out)
}

// rawErrorCode returns the code of an S3 error response.
func rawErrorCode(t *testing.T, body string) gofakes3.ErrorCode {
	t.Helper()
	var resp gofakes3.ErrorResponse
	if err := xml.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("not an error response: %v\n%s", err, body)
	}
	return resp.Code
}

// newBackendServer starts a server for a backend from createAllBackends, or
// for a backend that wraps it.
func newBackendServer(t *testing.T, bc backendTestCase, backend gofakes3.Backend) *testServer {
	t.Helper()
	if strings.HasPrefix(bc.name, "s3afero-single") {
		// The single bucket backend has its bucket already.
		return newTestServer(t, withBackend(backend), withoutInitialBuckets())
	}
	return newTestServer(t, withBackend(backend))
}

// listedObject returns the entry of key in a listing of the default bucket,
// read from the backend so that the modification time keeps its precision.
func listedObject(t *testing.T, ts *testServer, key string) gofakes3.Content {
	t.Helper()
	list, err := ts.backend.ListBucket(defaultBucket, nil, gofakes3.ListBucketPage{})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range list.Contents {
		if item.Key == key {
			return *item
		}
	}
	t.Fatalf("%q is not listed", key)
	return gofakes3.Content{}
}

// versionList describes every version and delete marker in the default
// bucket, to compare them before and after a request.
func versionList(t *testing.T, ts *testServer) []string {
	t.Helper()
	out, err := ts.s3Client().ListObjectVersions(context.TODO(), &s3.ListObjectVersionsInput{Bucket: aws.String(defaultBucket)})
	if err != nil {
		t.Fatal(err)
	}
	var list []string
	for _, v := range out.Versions {
		list = append(list, fmt.Sprintf("version %s %s latest=%v modified=%s etag=%s size=%d",
			aws.ToString(v.Key), aws.ToString(v.VersionId), aws.ToBool(v.IsLatest),
			aws.ToTime(v.LastModified).UTC().Format(time.RFC3339Nano), aws.ToString(v.ETag), aws.ToInt64(v.Size)))
	}
	for _, m := range out.DeleteMarkers {
		list = append(list, fmt.Sprintf("marker %s %s latest=%v modified=%s",
			aws.ToString(m.Key), aws.ToString(m.VersionId), aws.ToBool(m.IsLatest),
			aws.ToTime(m.LastModified).UTC().Format(time.RFC3339Nano)))
	}
	sort.Strings(list)
	return list
}

func TestObjectTagging(t *testing.T) {
	runWithAllBackends(t, testObjectTagging)
}

func testObjectTagging(t *testing.T, ts *testServer) {
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket, key := aws.String(defaultBucket), aws.String("object")

	// Every character S3 allows besides letters and numbers.
	const value = "a b+c=d/e@f:g._-"

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket:   bucket,
		Key:      key,
		Body:     strings.NewReader("hello"),
		Metadata: map[string]string{"test": "test"},
	})
	ts.OK(err)
	assertTags(t, ts, "object", map[string]string{})

	_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
		Bucket:  bucket,
		Key:     key,
		Tagging: tagging("env", "test", "team", value),
	})
	ts.OK(err)
	if body := ts.backendGetString(defaultBucket, "object", nil); body != "hello" {
		t.Fatalf("PutObjectTagging changed the object to %q", body)
	}
	assertTags(t, ts, "object", map[string]string{"env": "test", "team": value})

	obj, err := svc.GetObject(ctx, &s3.GetObjectInput{Bucket: bucket, Key: key})
	ts.OK(err)
	obj.Body.Close()
	if obj.Metadata["test"] != "test" {
		t.Fatalf("PutObjectTagging dropped the metadata: %v", obj.Metadata)
	}
	if n := aws.ToInt32(obj.TagCount); n != 2 {
		t.Fatalf("x-amz-tagging-count: got %d, want 2", n)
	}

	_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key})
	ts.OK(err)
	if body := ts.backendGetString(defaultBucket, "object", nil); body != "hello" {
		t.Fatalf("DeleteObjectTagging changed the object to %q", body)
	}
	assertTags(t, ts, "object", map[string]string{})
}

// Every bundled backend changes tags in place.
func TestBundledBackendsImplementTagging(t *testing.T) {
	for _, bc := range createAllBackends(t) {
		if bc.cleanup != nil {
			defer bc.cleanup()
		}
		if _, ok := bc.backend.(gofakes3.TaggingBackend); !ok {
			t.Errorf("%s does not implement gofakes3.TaggingBackend", bc.name)
		}
	}
}

// Tagging changes the tags of an object and nothing else: not its contents,
// its ETag, its metadata, its version or its modification time.
func TestObjectTaggingLeavesObjectAlone(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		svc := ts.s3Client()
		ctx := context.TODO()
		bucket, key := aws.String(defaultBucket), aws.String("object")

		_, err := svc.PutObject(ctx, &s3.PutObjectInput{
			Bucket:      bucket,
			Key:         key,
			Body:        strings.NewReader("hello"),
			ContentType: aws.String("text/plain"),
			Metadata:    map[string]string{"test": "test"},
		})
		ts.OK(err)

		headBefore, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
		ts.OK(err)
		listedBefore := listedObject(t, ts, "object")

		// Writing the object again would move its modification time.
		time.Sleep(20 * time.Millisecond)

		for _, step := range []struct {
			name string
			do   func() error
		}{
			{"PutObjectTagging", func() error {
				_, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("k", "v")})
				return err
			}},
			{"DeleteObjectTagging", func() error {
				_, err := svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key})
				return err
			}},
		} {
			if err := step.do(); err != nil {
				t.Fatalf("%s: %v", step.name, err)
			}

			head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
			ts.OK(err)
			if aws.ToString(head.ETag) != aws.ToString(headBefore.ETag) ||
				aws.ToInt64(head.ContentLength) != aws.ToInt64(headBefore.ContentLength) ||
				aws.ToString(head.ContentType) != aws.ToString(headBefore.ContentType) ||
				aws.ToString(head.VersionId) != aws.ToString(headBefore.VersionId) ||
				!aws.ToTime(head.LastModified).Equal(aws.ToTime(headBefore.LastModified)) ||
				!reflect.DeepEqual(head.Metadata, headBefore.Metadata) {
				t.Fatalf("%s changed the object:\nbefore: %+v\nafter:  %+v", step.name, headBefore, head)
			}

			listed := listedObject(t, ts, "object")
			if !listed.LastModified.Equal(listedBefore.LastModified.Time) || listed.ETag != listedBefore.ETag || listed.Size != listedBefore.Size {
				t.Fatalf("%s changed the listing:\nbefore: %+v\nafter:  %+v", step.name, listedBefore, listed)
			}

			if body := ts.backendGetString(defaultBucket, "object", nil); body != "hello" {
				t.Fatalf("%s changed the contents to %q", step.name, body)
			}
		}
	})
}

// PutObject takes tags from x-amz-tagging, and an overwrite replaces them.
func TestPutObjectTaggingHeader(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket:  aws.String(defaultBucket),
		Key:     aws.String("object"),
		Body:    strings.NewReader("hello"),
		Tagging: aws.String("a=1&b=two%20words"),
	})
	ts.OK(err)
	assertTags(t, ts, "object", map[string]string{"a": "1", "b": "two words"})

	_, err = svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(defaultBucket),
		Key:    aws.String("object"),
		Body:   strings.NewReader("world"),
	})
	ts.OK(err)
	assertTags(t, ts, "object", map[string]string{})
}

func TestObjectTaggingInvalid(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	ts.backendPutString(defaultBucket, "object", nil, "hello")

	var tooMany []string
	for i := 0; i < 11; i++ {
		tooMany = append(tooMany, fmt.Sprintf("k%d", i), "v")
	}
	for _, tc := range []struct {
		name string
		tags *s3types.Tagging
	}{
		{"too many tags", tagging(tooMany...)},
		{"empty key", tagging("", "v")},
		{"key too long", tagging(strings.Repeat("k", 129), "v")},
		{"value too long", tagging("k", strings.Repeat("v", 257))},
		{"reserved prefix", tagging("aws:k", "v")},
		{"reserved prefix in upper case", tagging("AWS:k", "v")},
		{"duplicate key", tagging("k", "1", "k", "2")},
	} {
		_, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
			Bucket:  aws.String(defaultBucket),
			Key:     aws.String("object"),
			Tagging: tc.tags,
		})
		if !hasErrorCode(err, gofakes3.ErrInvalidTag) {
			t.Errorf("%s: expected InvalidTag, got %v", tc.name, err)
		}
	}
	assertTags(t, ts, "object", map[string]string{})

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket:  aws.String(defaultBucket),
		Key:     aws.String("other"),
		Body:    strings.NewReader("hello"),
		Tagging: aws.String("k=1&k=2"),
	})
	if !hasErrorCode(err, gofakes3.ErrInvalidTag) {
		t.Fatalf("x-amz-tagging with a duplicate key: expected InvalidTag, got %v", err)
	}
}

// S3 allows letters, numbers, spaces and + - = . _ : / @ in a tag, and
// nothing else.
func TestObjectTaggingCharacters(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	ts.backendPutString(defaultBucket, "object", nil, "hello")

	put := func(key, value string) error {
		_, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("object"), Tagging: tagging(key, value),
		})
		return err
	}

	for _, text := range []string{
		"a b+c=d/e@f:g._-",
		"Grüße",
		"ключ",
		"標籤",
		"٤٢",       // Arabic-Indic digits
		"a\u00a0b", // no-break space, a space separator
	} {
		if err := put(text, text); err != nil {
			t.Errorf("%q: %v", text, err)
			continue
		}
		assertTags(t, ts, "object", map[string]string{text: text})
	}

	ts.OK(put("keep", "this"))
	for _, text := range []string{
		"a&b", "a!b", "a,b", "a;b", "a#b", "a%b", "a*b", "a?b", "a\"b", "a'b", "a<b", "a(b)", "a\\b", "a|b", "a~b",
		"a\nb", "a\tb", "a\rb",
		"\U0001F600", // an emoji is neither a letter nor a number
	} {
		if err := put(text, "v"); !hasErrorCode(err, gofakes3.ErrInvalidTag) || httpStatus(err) != http.StatusBadRequest {
			t.Errorf("key %q: expected InvalidTag, got %v", text, err)
		}
		if err := put("k", text); !hasErrorCode(err, gofakes3.ErrInvalidTag) || httpStatus(err) != http.StatusBadRequest {
			t.Errorf("value %q: expected InvalidTag, got %v", text, err)
		}
	}
	assertTags(t, ts, "object", map[string]string{"keep": "this"})

	// The same rules hold for the x-amz-tagging header.
	for _, header := range []string{"k=a%26b", "k=a%21b", "k=a%0Ab", "a%26b=v", "k=%F0%9F%98%80"} {
		_, err := svc.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("other"), Body: strings.NewReader("hello"), Tagging: aws.String(header),
		})
		if !hasErrorCode(err, gofakes3.ErrInvalidTag) {
			t.Errorf("PutObject with x-amz-tagging %q: expected InvalidTag, got %v", header, err)
		}
		_, err = svc.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("other"), Tagging: aws.String(header),
		})
		if !hasErrorCode(err, gofakes3.ErrInvalidTag) {
			t.Errorf("CreateMultipartUpload with x-amz-tagging %q: expected InvalidTag, got %v", header, err)
		}
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("other"), CopySource: aws.String(defaultBucket + "/object"),
			TaggingDirective: s3types.TaggingDirectiveReplace, Tagging: aws.String(header),
		})
		if !hasErrorCode(err, gofakes3.ErrInvalidTag) {
			t.Errorf("CopyObject with x-amz-tagging %q: expected InvalidTag, got %v", header, err)
		}
	}
	if exists, _ := ts.backendObjectExists(defaultBucket, "other"); exists {
		t.Fatal("a request with invalid tags created the object")
	}
}

// S3 measures tags in UTF-16 code units: a character outside the Basic
// Multilingual Plane counts twice.
func TestObjectTaggingLengthInUTF16(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	ts.backendPutString(defaultBucket, "object", nil, "hello")

	const (
		bmp    = "é"          // one code unit, two bytes in UTF-8
		astral = "\U00010400" // a letter that takes a surrogate pair
		emoji  = "\U0001F600"
	)

	for _, tc := range []struct {
		name       string
		key, value string
		valid      bool
	}{
		{"key of 128 units", strings.Repeat(bmp, 128), "v", true},
		{"key of 129 units", strings.Repeat(bmp, 129), "v", false},
		{"key of 64 surrogate pairs", strings.Repeat(astral, 64), "v", true},
		{"key of 65 surrogate pairs", strings.Repeat(astral, 65), "v", false},
		{"key of 127 units and a surrogate pair", strings.Repeat("k", 127) + astral, "v", false},
		{"value of 256 units", "k", strings.Repeat(bmp, 256), true},
		{"value of 257 units", "k", strings.Repeat(bmp, 257), false},
		{"value of 128 surrogate pairs", "k", strings.Repeat(astral, 128), true},
		{"value of 129 surrogate pairs", "k", strings.Repeat(astral, 129), false},
		{"value of 255 units and a surrogate pair", "k", strings.Repeat("v", 255) + astral, false},
		// An emoji takes a surrogate pair too, but is not allowed in a tag at all.
		{"key of 65 emoji", strings.Repeat(emoji, 65), "v", false},
		{"value of 129 emoji", "k", strings.Repeat(emoji, 129), false},
		{"key of one emoji", emoji, "v", false},
	} {
		ts.OKAll(svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(defaultBucket), Key: aws.String("object")}))

		_, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("object"), Tagging: tagging(tc.key, tc.value),
		})
		if tc.valid {
			if err != nil {
				t.Errorf("%s: %v", tc.name, err)
				continue
			}
			assertTags(t, ts, "object", map[string]string{tc.key: tc.value})
		} else {
			if !hasErrorCode(err, gofakes3.ErrInvalidTag) {
				t.Errorf("%s: expected InvalidTag, got %v", tc.name, err)
			}
			assertTags(t, ts, "object", map[string]string{})
		}
	}
}

// A full tag set is larger than the metadata size limit, which is for the
// rest of the metadata.
func TestObjectTaggingNotCountedAsMetadata(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	want := map[string]string{}
	values := url.Values{}
	for i := 0; i < 10; i++ {
		key, value := fmt.Sprintf("key%d", i), strings.Repeat(strconv.Itoa(i), 250)
		want[key] = value
		values.Set(key, value)
	}
	header := values.Encode()
	if len(header) <= gofakes3.DefaultMetadataSizeLimit {
		t.Fatalf("the tags take %d bytes, which is within the metadata size limit", len(header))
	}

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("put"), Body: strings.NewReader("hello"),
		Metadata: map[string]string{"small": "value"}, Tagging: aws.String(header),
	})
	ts.OK(err)
	assertTags(t, ts, "put", want)

	mpu, err := svc.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("multipart"), Tagging: aws.String(header),
	})
	ts.OK(err)
	part := ts.uploadPart(defaultBucket, "multipart", aws.ToString(mpu.UploadId), 1, []byte("hello"))
	ts.assertCompleteUpload(defaultBucket, "multipart", aws.ToString(mpu.UploadId), []s3types.CompletedPart{part}, "hello")
	assertTags(t, ts, "multipart", want)

	_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("copy"), CopySource: aws.String(defaultBucket + "/put"),
	})
	ts.OK(err)
	assertTags(t, ts, "copy", want)

	// Ten tags of the greatest length there is.
	var longest []string
	wantLongest := map[string]string{}
	for i := 0; i < 10; i++ {
		key, value := strings.Repeat(strconv.Itoa(i), 128), strings.Repeat(strconv.Itoa(i), 256)
		longest = append(longest, key, value)
		wantLongest[key] = value
	}
	_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("put"), Tagging: tagging(longest...),
	})
	ts.OK(err)
	assertTags(t, ts, "put", wantLongest)

	// The limit still holds for the metadata itself.
	_, err = svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("large"), Body: strings.NewReader("hello"),
		Metadata: map[string]string{"large": strings.Repeat("m", gofakes3.DefaultMetadataSizeLimit)}, Tagging: aws.String("k=v"),
	})
	if !hasErrorCode(err, gofakes3.ErrMetadataTooLarge) {
		t.Fatalf("metadata above the limit: expected MetadataTooLarge, got %v", err)
	}
}

// A browser upload passes its form fields on as metadata. The tags among them
// are outside of the metadata size limit, so they are held to their own.
func TestBrowserUploadTagging(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()

	upload := func(key string, fields map[string]string) (*http.Response, string) {
		t.Helper()
		var body bytes.Buffer
		w := multipart.NewWriter(&body)
		ts.OK(w.WriteField("key", key))
		for name, value := range fields {
			ts.OK(w.WriteField(name, value))
		}
		file, err := w.CreateFormFile("file", "upload")
		ts.OK(err)
		_, err = file.Write([]byte("hello"))
		ts.OK(err)
		ts.OK(w.Close())

		req, err := http.NewRequest("POST", ts.url("/"+defaultBucket), &body)
		ts.OK(err)
		req.Header.Set("Content-Type", w.FormDataContentType())
		res, err := httpClient().Do(req)
		ts.OK(err)
		defer res.Body.Close()
		out, err := io.ReadAll(res.Body)
		ts.OK(err)
		return res, string(out)
	}

	if res, out := upload("tagged", map[string]string{"X-Amz-Tagging": "a=1&b=2"}); res.StatusCode != http.StatusOK {
		t.Fatalf("upload with tags: got status %d: %s", res.StatusCode, out)
	}
	assertTags(t, ts, "tagged", map[string]string{"a": "1", "b": "2"})

	for _, tags := range []string{"k=" + strings.Repeat("v", 3*gofakes3.DefaultMetadataSizeLimit), "k=a%26b", "k=1&k=2"} {
		if res, _ := upload("invalid", map[string]string{"X-Amz-Tagging": tags}); res.StatusCode != http.StatusBadRequest {
			t.Errorf("upload with %d bytes of invalid tags: got status %d, want 400", len(tags), res.StatusCode)
		}
	}
	if exists, _ := ts.backendObjectExists(defaultBucket, "invalid"); exists {
		t.Fatal("an upload with invalid tags created the object")
	}
}

// A browser form sends the tags of the object in its field 'tagging', as the
// XML document that PutObjectTagging takes.
func TestBrowserUploadTaggingField(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()

	upload := func(key string, fields map[string]string) (*http.Response, string) {
		t.Helper()
		var body bytes.Buffer
		w := multipart.NewWriter(&body)
		ts.OK(w.WriteField("key", key))
		for name, value := range fields {
			ts.OK(w.WriteField(name, value))
		}
		file, err := w.CreateFormFile("file", "upload")
		ts.OK(err)
		_, err = file.Write([]byte("hello"))
		ts.OK(err)
		ts.OK(w.Close())

		req, err := http.NewRequest("POST", ts.url("/"+defaultBucket), &body)
		ts.OK(err)
		req.Header.Set("Content-Type", w.FormDataContentType())
		res, err := httpClient().Do(req)
		ts.OK(err)
		defer res.Body.Close()
		out, err := io.ReadAll(res.Body)
		ts.OK(err)
		return res, string(out)
	}

	const document = `<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>b</Key><Value>two words</Value></Tag></TagSet></Tagging>`

	if res, out := upload("tagged", map[string]string{"tagging": document}); res.StatusCode != http.StatusOK {
		t.Fatalf("upload with tags: got status %d: %s", res.StatusCode, out)
	}
	assertTags(t, ts, "tagged", map[string]string{"a": "1", "b": "two words"})
	if body := ts.backendGetString(defaultBucket, "tagged", nil); body != "hello" {
		t.Fatalf("uploaded %q", body)
	}
	res, _ := rawRequest(t, ts, "HEAD", "/"+defaultBucket+"/tagged", "", nil)
	if got := res.Header.Get("x-amz-tagging-count"); got != "2" {
		t.Fatalf("x-amz-tagging-count: got %q, want 2", got)
	}

	// The field is the one S3 defines; it goes before a header of another
	// request that the form names as well.
	if res, out := upload("both", map[string]string{"tagging": document, "X-Amz-Tagging": "c=3"}); res.StatusCode != http.StatusOK {
		t.Fatalf("upload with both fields: got status %d: %s", res.StatusCode, out)
	}
	assertTags(t, ts, "both", map[string]string{"a": "1", "b": "two words"})

	// An empty tag set and an empty field: an object without tags.
	for key, value := range map[string]string{"empty-set": `<Tagging><TagSet/></Tagging>`, "empty-field": ""} {
		if res, out := upload(key, map[string]string{"tagging": value}); res.StatusCode != http.StatusOK {
			t.Fatalf("%s: got status %d: %s", key, res.StatusCode, out)
		}
		assertTags(t, ts, key, map[string]string{})
	}

	var tooMany strings.Builder
	tooMany.WriteString("<Tagging><TagSet>")
	for i := 0; i < 11; i++ {
		fmt.Fprintf(&tooMany, "<Tag><Key>k%d</Key><Value>v</Value></Tag>", i)
	}
	tooMany.WriteString("</TagSet></Tagging>")

	for _, tc := range []struct {
		name  string
		value string
		code  gofakes3.ErrorCode
	}{
		{"truncated", `<Tagging><TagSet>`, gofakes3.ErrMalformedXML},
		{"no TagSet", `<Tagging/>`, gofakes3.ErrMalformedXML},
		{"no Value", `<Tagging><TagSet><Tag><Key>k</Key></Tag></TagSet></Tagging>`, gofakes3.ErrMalformedXML},
		{"more after the document", `<Tagging><TagSet/></Tagging><broken`, gofakes3.ErrMalformedXML},
		{"URL-encoded tags", `a=1&b=2`, gofakes3.ErrMalformedXML},
		{"character", `<Tagging><TagSet><Tag><Key>k</Key><Value>a&amp;b</Value></Tag></TagSet></Tagging>`, gofakes3.ErrInvalidTag},
		{"duplicate key", `<Tagging><TagSet><Tag><Key>k</Key><Value>1</Value></Tag><Tag><Key>k</Key><Value>2</Value></Tag></TagSet></Tagging>`, gofakes3.ErrInvalidTag},
		{"too many tags", tooMany.String(), gofakes3.ErrInvalidTag},
	} {
		res, out := upload("invalid", map[string]string{"tagging": tc.value})
		if res.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: got status %d, want 400: %s", tc.name, res.StatusCode, out)
		} else if code := rawErrorCode(t, out); code != tc.code {
			t.Errorf("%s: got code %q, want %q", tc.name, code, tc.code)
		}
	}
	if exists, _ := ts.backendObjectExists(defaultBucket, "invalid"); exists {
		t.Fatal("an upload with invalid tags created the object")
	}
}

// Tagging requests for a missing object must neither succeed nor create it.
func TestObjectTaggingMissingObject(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		svc := ts.s3Client()
		ctx := context.TODO()
		bucket, key := aws.String(defaultBucket), aws.String("missing")

		_, err := svc.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: bucket, Key: key})
		assertErrorStatus(t, "GetObjectTagging", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
		_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("k", "v")})
		assertErrorStatus(t, "PutObjectTagging", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
		_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key})
		assertErrorStatus(t, "DeleteObjectTagging", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)

		if exists, _ := ts.backendObjectExists(defaultBucket, "missing"); exists {
			t.Fatal("a tagging request created the object")
		}

		_, err = svc.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: aws.String("no-such-bucket"), Key: key})
		assertErrorStatus(t, "GetObjectTagging in a missing bucket", err, gofakes3.ErrNoSuchBucket, http.StatusNotFound)
		_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: aws.String("no-such-bucket"), Key: key, Tagging: tagging("k", "v")})
		assertErrorStatus(t, "PutObjectTagging in a missing bucket", err, gofakes3.ErrNoSuchBucket, http.StatusNotFound)
	})
}

// Bucket tags are not stored, but tagging requests must not reach the bucket
// handlers: DeleteBucket removes an empty bucket.
func TestBucketTagging(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket := aws.String(defaultBucket)

	_, err := svc.GetBucketTagging(ctx, &s3.GetBucketTaggingInput{Bucket: bucket})
	if !hasErrorCode(err, gofakes3.ErrNoSuchTagSet) {
		t.Errorf("GetBucketTagging: expected NoSuchTagSet, got %v", err)
	}
	_, err = svc.PutBucketTagging(ctx, &s3.PutBucketTaggingInput{Bucket: bucket, Tagging: tagging("k", "v")})
	if !hasErrorCode(err, gofakes3.ErrNotImplemented) {
		t.Errorf("PutBucketTagging: expected NotImplemented, got %v", err)
	}
	_, err = svc.DeleteBucketTagging(ctx, &s3.DeleteBucketTaggingInput{Bucket: bucket})
	ts.OK(err)

	exists, err := ts.backend.BucketExists(defaultBucket)
	ts.OK(err)
	if !exists {
		t.Fatal("DeleteBucketTagging deleted the bucket")
	}
}

// A method that '?tagging' does not take is answered with 405, not with 400.
func TestTaggingMethodNotAllowed(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	ts.backendPutString(defaultBucket, "object", nil, "hello")

	for _, tc := range []struct{ method, target string }{
		{"POST", "/" + defaultBucket + "/object?tagging"},
		{"PATCH", "/" + defaultBucket + "/object?tagging"},
		{"POST", "/" + defaultBucket + "?tagging"},
		{"PATCH", "/" + defaultBucket + "/object"},
	} {
		res, body := rawRequest(t, ts, tc.method, tc.target, "", nil)
		if res.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s %s: got status %d, want 405", tc.method, tc.target, res.StatusCode)
			continue
		}
		if code := rawErrorCode(t, body); code != gofakes3.ErrMethodNotAllowed {
			t.Errorf("%s %s: got code %q, want MethodNotAllowed", tc.method, tc.target, code)
		}
	}
	if body := ts.backendGetString(defaultBucket, "object", nil); body != "hello" {
		t.Fatalf("the object is now %q", body)
	}
}

// A query string that does not parse must be refused. Dropping the parameters
// that are malformed turns a request for '?tagging' into one for the object
// itself: GET returns it, PUT overwrites it and DELETE removes it.
func TestMalformedQueryIsRefused(t *testing.T) {
	ts := newTestServer(t, withInitialBuckets(defaultBucket, "empty"))
	defer ts.Close()
	ts.backendPutString(defaultBucket, "object", map[string]string{"X-Amz-Tagging": "keep=1"}, "hello")

	object := "/" + defaultBucket + "/object"
	for _, tc := range []struct{ method, target string }{
		{"GET", object + "?tagging=%ZZ"},
		{"HEAD", object + "?tagging=%ZZ"},
		{"PUT", object + "?tagging=%ZZ"},
		{"DELETE", object + "?tagging=%ZZ"},
		{"POST", object + "?tagging=%ZZ"},
		{"PUT", object + "?tagging&versionId=%ZZ"},
		{"DELETE", object + "?tagging&versionId=%"},
		{"DELETE", object + "?%ZZ"},
		{"PUT", object + "?a=1;b=2"},
		{"DELETE", object + "?a=1;b=2"},
		{"GET", "/" + defaultBucket + "?tagging=%ZZ"},
		{"DELETE", "/empty?tagging=%ZZ"},
		{"PUT", "/created?tagging=%ZZ"},
		{"GET", "/?x=%ZZ"},
	} {
		res, body := rawRequest(t, ts, tc.method, tc.target, "overwritten", nil)
		if res.StatusCode != http.StatusBadRequest {
			t.Errorf("%s %s: got status %d, want 400", tc.method, tc.target, res.StatusCode)
		} else if tc.method != "HEAD" {
			if code := rawErrorCode(t, body); code != gofakes3.ErrInvalidArgument {
				t.Errorf("%s %s: got code %q, want InvalidArgument", tc.method, tc.target, code)
			}
		}
		if strings.Contains(body, "hello") {
			t.Errorf("%s %s returned the object", tc.method, tc.target)
		}
		if res.Header.Get("x-amz-request-id") == "" {
			t.Errorf("%s %s: no x-amz-request-id", tc.method, tc.target)
		}

		if exists, _ := ts.backendObjectExists(defaultBucket, "object"); !exists {
			t.Fatalf("%s %s deleted the object", tc.method, tc.target)
		}
		if got := ts.backendGetString(defaultBucket, "object", nil); got != "hello" {
			t.Fatalf("%s %s changed the object to %q", tc.method, tc.target, got)
		}
		assertTags(t, ts, "object", map[string]string{"keep": "1"})
		for bucket, want := range map[string]bool{"empty": true, "created": false} {
			exists, err := ts.backend.BucketExists(bucket)
			ts.OK(err)
			if exists != want {
				t.Fatalf("%s %s: bucket %q exists: %v, want %v", tc.method, tc.target, bucket, exists, want)
			}
		}
	}

	// A query that parses is routed as before.
	res, body := rawRequest(t, ts, "GET", object+"?tagging&x=%20", "", nil)
	if res.StatusCode != http.StatusOK || !strings.Contains(body, "<Key>keep</Key>") {
		t.Fatalf("GET ?tagging: got status %d and %s", res.StatusCode, body)
	}
}

// putTaggingRaw sends the body of a PutObjectTagging request for "object" as
// it is.
func putTaggingRaw(t *testing.T, ts *testServer, body string, header map[string]string) (*http.Response, string) {
	t.Helper()
	return rawRequest(t, ts, "PUT", "/"+defaultBucket+"/object?tagging", body, header)
}

// A Tagging must hold a TagSet and every Tag a Key and a Value. A body that
// lacks one of them is malformed: it must not be taken for an empty tag set,
// which removes all tags.
func TestPutObjectTaggingRequiredElements(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ts.backendPutString(defaultBucket, "object", nil, "hello")

	for _, tc := range []struct {
		name string
		body string
		code gofakes3.ErrorCode
		want map[string]string
	}{
		{"no TagSet", `<Tagging/>`, gofakes3.ErrMalformedXML, nil},
		{"no TagSet in an open element", `<Tagging></Tagging>`, gofakes3.ErrMalformedXML, nil},
		{"no Value", `<Tagging><TagSet><Tag><Key>k</Key></Tag></TagSet></Tagging>`, gofakes3.ErrMalformedXML, nil},
		{"no Key", `<Tagging><TagSet><Tag><Value>v</Value></Tag></TagSet></Tagging>`, gofakes3.ErrMalformedXML, nil},
		{"empty Tag", `<Tagging><TagSet><Tag/></TagSet></Tagging>`, gofakes3.ErrMalformedXML, nil},
		{"one Tag of two without Value", `<Tagging><TagSet><Tag><Key>a</Key><Value>1</Value></Tag><Tag><Key>b</Key></Tag></TagSet></Tagging>`, gofakes3.ErrMalformedXML, nil},
		{"other root element", `<Tags><TagSet/></Tags>`, gofakes3.ErrMalformedXML, nil},
		{"not XML", `tagging`, gofakes3.ErrMalformedXML, nil},
		{"truncated", `<Tagging><TagSet>`, gofakes3.ErrMalformedXML, nil},
		{"no body", ``, gofakes3.ErrMalformedXML, nil},
		{"broken element after the document", `<Tagging><TagSet/></Tagging><broken`, gofakes3.ErrMalformedXML, nil},
		{"element after the document", `<Tagging><TagSet/></Tagging><More/>`, gofakes3.ErrMalformedXML, nil},
		{"second document", `<Tagging><TagSet/></Tagging><Tagging><TagSet/></Tagging>`, gofakes3.ErrMalformedXML, nil},
		{"text after the document", `<Tagging><TagSet/></Tagging>more`, gofakes3.ErrMalformedXML, nil},
		{"text before the document", `more<Tagging><TagSet/></Tagging>`, gofakes3.ErrMalformedXML, nil},
		{"empty Key", `<Tagging><TagSet><Tag><Key></Key><Value>v</Value></Tag></TagSet></Tagging>`, gofakes3.ErrInvalidTag, nil},

		{"empty TagSet", `<Tagging><TagSet/></Tagging>`, "", map[string]string{}},
		{"white space and a comment after the document", "<Tagging><TagSet/></Tagging>\n<!-- that is all -->\n", "", map[string]string{}},
		{"white space and a comment before the document", "\n<!-- tags -->\n<Tagging><TagSet/></Tagging>", "", map[string]string{}},
		{"empty TagSet in an open element", `<Tagging><TagSet></TagSet></Tagging>`, "", map[string]string{}},
		{"empty Value", `<Tagging><TagSet><Tag><Key>k</Key><Value></Value></Tag></TagSet></Tagging>`, "", map[string]string{"k": ""}},
		{"self-closed Value", `<Tagging><TagSet><Tag><Key>k</Key><Value/></Tag></TagSet></Tagging>`, "", map[string]string{"k": ""}},
		{"namespace", `<?xml version="1.0" encoding="UTF-8"?><Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>`, "", map[string]string{"k": "v"}},
	} {
		_, err := svc.PutObjectTagging(context.TODO(), &s3.PutObjectTaggingInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("object"), Tagging: tagging("keep", "1"),
		})
		ts.OK(err)

		res, body := putTaggingRaw(t, ts, tc.body, nil)
		if tc.code == "" {
			if res.StatusCode != http.StatusOK {
				t.Errorf("%s: got status %d: %s", tc.name, res.StatusCode, body)
				continue
			}
			assertTags(t, ts, "object", tc.want)
			continue
		}

		if res.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: got status %d, want 400: %s", tc.name, res.StatusCode, body)
		} else if code := rawErrorCode(t, body); code != tc.code {
			t.Errorf("%s: got code %q, want %q", tc.name, code, tc.code)
		}
		assertTags(t, ts, "object", map[string]string{"keep": "1"})
	}
}

// PutObjectTagging checks its body against Content-MD5 before it changes
// anything.
func TestPutObjectTaggingContentMD5(t *testing.T) {
	const body = `<Tagging><TagSet><Tag><Key>new</Key><Value>1</Value></Tag></TagSet></Tagging>`
	digest := hashMD5Bytes([]byte(body)).Base64()

	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ts.backendPutString(defaultBucket, "object", map[string]string{"X-Amz-Tagging": "keep=1"}, "hello")

	for _, tc := range []struct {
		name string
		md5  string
		code gofakes3.ErrorCode
	}{
		{"not base64", "not base64!", gofakes3.ErrInvalidDigest},
		{"not 16 bytes", base64.StdEncoding.EncodeToString([]byte("short")), gofakes3.ErrInvalidDigest},
		{"empty", "", gofakes3.ErrInvalidDigest},
		{"digest of another body", hashMD5Bytes([]byte("another body")).Base64(), gofakes3.ErrBadDigest},
	} {
		res, out := putTaggingRaw(t, ts, body, map[string]string{"Content-MD5": tc.md5})
		if res.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: got status %d, want 400: %s", tc.name, res.StatusCode, out)
		} else if code := rawErrorCode(t, out); code != tc.code {
			t.Errorf("%s: got code %q, want %q", tc.name, code, tc.code)
		}
		assertTags(t, ts, "object", map[string]string{"keep": "1"})
	}

	// The SDK sends the header as it is given.
	_, err := svc.PutObjectTagging(context.TODO(), &s3.PutObjectTaggingInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("object"), Tagging: tagging("new", "1"),
		ContentMD5: aws.String(hashMD5Bytes([]byte("another body")).Base64()),
	})
	assertErrorStatus(t, "PutObjectTagging with the digest of another body", err, gofakes3.ErrBadDigest, http.StatusBadRequest)
	assertTags(t, ts, "object", map[string]string{"keep": "1"})

	res, out := putTaggingRaw(t, ts, body, map[string]string{"Content-MD5": digest})
	if res.StatusCode != http.StatusOK {
		t.Fatalf("matching Content-MD5: got status %d: %s", res.StatusCode, out)
	}
	assertTags(t, ts, "object", map[string]string{"new": "1"})

	t.Run("without integrity check", func(t *testing.T) {
		ts := newTestServer(t, withFakerOptions(gofakes3.WithIntegrityCheck(false)))
		defer ts.Close()
		ts.backendPutString(defaultBucket, "object", nil, "hello")

		res, out := putTaggingRaw(t, ts, body, map[string]string{"Content-MD5": hashMD5Bytes([]byte("another body")).Base64()})
		if res.StatusCode != http.StatusOK {
			t.Fatalf("got status %d: %s", res.StatusCode, out)
		}
		assertTags(t, ts, "object", map[string]string{"new": "1"})
	})
}

// PutObjectTagging checks its body against the checksums that the request
// has, and a checksum that the request announces has to be there. Current
// SDKs send one with every request.
func TestPutObjectTaggingChecksum(t *testing.T) {
	const body = `<Tagging><TagSet><Tag><Key>new</Key><Value>1</Value></Tag></TagSet></Tagging>`

	ts := newTestServer(t)
	defer ts.Close()
	ts.backendPutString(defaultBucket, "object", map[string]string{"X-Amz-Tagging": "keep=1"}, "hello")

	for _, tc := range []struct {
		name   string
		header map[string]string
		code   gofakes3.ErrorCode
	}{
		{"announced and missing", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "CRC32"}, gofakes3.ErrInvalidDigest},
		{"announced and empty", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "CRC32", "X-Amz-Checksum-Crc32": ""}, gofakes3.ErrInvalidDigest},
		{"announced as one kind, sent as another", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "SHA256", "X-Amz-Checksum-Crc32": crc32Base64(body)}, gofakes3.ErrInvalidDigest},
		{"of another body", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "CRC32", "X-Amz-Checksum-Crc32": crc32Base64("another body")}, gofakes3.ErrBadDigest},
		{"of another body, not announced", map[string]string{"X-Amz-Checksum-Crc32": crc32Base64("another body")}, gofakes3.ErrBadDigest},
		{"not base64", map[string]string{"X-Amz-Checksum-Crc32": "!!!!"}, gofakes3.ErrInvalidDigest},
		{"of another length", map[string]string{"X-Amz-Checksum-Crc32": sha256Base64(body)}, gofakes3.ErrInvalidDigest},
		{"empty", map[string]string{"X-Amz-Checksum-Sha256": ""}, gofakes3.ErrInvalidDigest},
		{"SHA256 of another body", map[string]string{"X-Amz-Checksum-Sha256": sha256Base64("another body")}, gofakes3.ErrBadDigest},
		{"one of two of another body", map[string]string{"X-Amz-Checksum-Crc32": crc32Base64(body), "X-Amz-Checksum-Sha256": sha256Base64("another body")}, gofakes3.ErrBadDigest},
		{"unknown algorithm", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "MD4"}, gofakes3.ErrInvalidArgument},
	} {
		res, out := putTaggingRaw(t, ts, body, tc.header)
		if res.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: got status %d, want 400: %s", tc.name, res.StatusCode, out)
		} else if code := rawErrorCode(t, out); code != tc.code {
			t.Errorf("%s: got code %q, want %q", tc.name, code, tc.code)
		}
		assertTags(t, ts, "object", map[string]string{"keep": "1"})
	}

	for _, header := range []map[string]string{
		{"X-Amz-Sdk-Checksum-Algorithm": "CRC32", "X-Amz-Checksum-Crc32": crc32Base64(body)},
		{"X-Amz-Sdk-Checksum-Algorithm": "sha256", "X-Amz-Checksum-Sha256": sha256Base64(body)},
		{"X-Amz-Checksum-Crc32": crc32Base64(body), "X-Amz-Checksum-Sha256": sha256Base64(body), "Content-MD5": hashMD5Bytes([]byte(body)).Base64()},
	} {
		ts.backendPutString(defaultBucket, "object", map[string]string{"X-Amz-Tagging": "keep=1"}, "hello")
		res, out := putTaggingRaw(t, ts, body, header)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("with %v: got status %d: %s", header, res.StatusCode, out)
		}
		assertTags(t, ts, "object", map[string]string{"new": "1"})
	}

	t.Run("without integrity check", func(t *testing.T) {
		ts := newTestServer(t, withFakerOptions(gofakes3.WithIntegrityCheck(false)))
		defer ts.Close()
		ts.backendPutString(defaultBucket, "object", nil, "hello")

		res, out := putTaggingRaw(t, ts, body, map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "CRC32", "X-Amz-Checksum-Crc32": crc32Base64("another body")})
		if res.StatusCode != http.StatusOK {
			t.Fatalf("got status %d: %s", res.StatusCode, out)
		}
		assertTags(t, ts, "object", map[string]string{"new": "1"})
	})
}

// Next to the file of an object and next to its metadata, the file system
// backends write files of their own. Their names must not depend on the
// length of the key: the name of the metadata is made of the whole key and is
// 253 bytes long for a key of 220 bytes, and a file system takes 255.
func TestObjectWithLongKey(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		svc := ts.s3Client()
		ctx := context.TODO()
		bucket := aws.String(defaultBucket)

		for _, key := range []string{strings.Repeat("k", 220), "dir/" + strings.Repeat("n", 216)} {
			if len(key) != 220 {
				t.Fatalf("the key has %d bytes", len(key))
			}
			_, err := svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: strings.NewReader("hello"), Tagging: aws.String("a=1")})
			if err != nil {
				t.Fatalf("PutObject with a key of %d bytes: %v", len(key), err)
			}
			assertTags(t, ts, key, map[string]string{"a": "1"})

			_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: aws.String(key), Tagging: tagging("b", "2")})
			if err != nil {
				t.Fatalf("PutObjectTagging with a key of %d bytes: %v", len(key), err)
			}
			assertTags(t, ts, key, map[string]string{"b": "2"})

			// Onto itself, and to another key of that length.
			for _, dst := range []string{key, key[:len(key)-1] + "2"} {
				_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
					Bucket: bucket, Key: aws.String(dst), CopySource: aws.String(defaultBucket + "/" + key),
					MetadataDirective: s3types.MetadataDirectiveReplace, Metadata: map[string]string{"copied": "yes"},
				})
				if err != nil {
					t.Fatalf("CopyObject with a key of %d bytes: %v", len(dst), err)
				}
				assertTags(t, ts, dst, map[string]string{"b": "2"})
				if body := ts.backendGetString(defaultBucket, dst, nil); body != "hello" {
					t.Fatalf("the copy is %q", body)
				}
			}

			_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: aws.String(key)})
			if err != nil {
				t.Fatalf("DeleteObjectTagging with a key of %d bytes: %v", len(key), err)
			}
			assertTags(t, ts, key, map[string]string{})
			if body := ts.backendGetString(defaultBucket, key, nil); body != "hello" {
				t.Fatalf("the object is %q", body)
			}
		}
	})
}

func TestCopyObjectTagging(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket:  aws.String(defaultBucket),
		Key:     aws.String("src"),
		Body:    strings.NewReader("hello"),
		Tagging: aws.String("a=1"),
	})
	ts.OK(err)

	for _, tc := range []struct {
		name      string
		directive s3types.TaggingDirective
		tagging   *string
		want      map[string]string
	}{
		{"default copies the source tags", "", nil, map[string]string{"a": "1"}},
		{"COPY copies the source tags", s3types.TaggingDirectiveCopy, nil, map[string]string{"a": "1"}},
		{"COPY ignores the request tags", "copy", aws.String("b=2"), map[string]string{"a": "1"}},
		{"COPY does not validate the request tags", s3types.TaggingDirectiveCopy, aws.String("b=a%26b"), map[string]string{"a": "1"}},
		{"REPLACE takes the request tags", s3types.TaggingDirectiveReplace, aws.String("b=2"), map[string]string{"b": "2"}},
		{"the directive is not case sensitive", "replace", aws.String("c=3"), map[string]string{"c": "3"}},
		{"REPLACE without tags", s3types.TaggingDirectiveReplace, nil, map[string]string{}},
	} {
		_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket:           aws.String(defaultBucket),
			Key:              aws.String("dst"),
			CopySource:       aws.String(defaultBucket + "/src"),
			TaggingDirective: tc.directive,
			Tagging:          tc.tagging,
		})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		assertTags(t, ts, "dst", tc.want)
	}
}

// A directive that is neither COPY nor REPLACE is an error, not COPY.
func TestCopyObjectUnknownDirective(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	ts.backendPutString(defaultBucket, "src", map[string]string{"X-Amz-Tagging": "a=1"}, "hello")

	_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"),
		TaggingDirective: "REPLACE-ALL", Tagging: aws.String("b=2"),
	})
	assertErrorStatus(t, "unknown x-amz-tagging-directive", err, gofakes3.ErrInvalidArgument, http.StatusBadRequest)

	_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"),
		MetadataDirective: "MERGE",
	})
	assertErrorStatus(t, "unknown x-amz-metadata-directive", err, gofakes3.ErrInvalidArgument, http.StatusBadRequest)

	if exists, _ := ts.backendObjectExists(defaultBucket, "dst"); exists {
		t.Fatal("a copy with an unknown directive created the destination")
	}

	// The response names the header and its value.
	res, body := rawRequest(t, ts, "PUT", "/"+defaultBucket+"/dst", "", map[string]string{
		"X-Amz-Copy-Source": defaultBucket + "/src", "X-Amz-Tagging-Directive": "REPLACE-ALL",
	})
	if res.StatusCode != http.StatusBadRequest || !strings.Contains(body, "<ArgumentName>x-amz-tagging-directive</ArgumentName>") || !strings.Contains(body, "<ArgumentValue>REPLACE-ALL</ArgumentValue>") {
		t.Fatalf("got status %d and %s", res.StatusCode, body)
	}
}

// x-amz-metadata-directive REPLACE drops the metadata the request leaves
// out. Copying an object onto itself with it is how clients change metadata.
func TestCopyObjectMetadataDirective(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		svc := ts.s3Client()
		ctx := context.TODO()
		bucket, key := aws.String(defaultBucket), aws.String("object")
		body := strings.Repeat("contents ", 1000)

		put := func() {
			_, err := svc.PutObject(ctx, &s3.PutObjectInput{
				Bucket: bucket, Key: key, Body: strings.NewReader(body), ContentType: aws.String("text/plain"),
				Metadata: map[string]string{"one": "1", "two": "2"}, Tagging: aws.String("t=1"),
			})
			ts.OK(err)
		}
		head := func(key string) *s3.HeadObjectOutput {
			out, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: aws.String(key)})
			ts.OK(err)
			return out
		}

		// COPY, the default: the metadata of the source is kept.
		put()
		_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: bucket, Key: aws.String("copy"), CopySource: aws.String(defaultBucket + "/object"),
		})
		ts.OK(err)
		if out := head("copy"); !reflect.DeepEqual(out.Metadata, map[string]string{"one": "1", "two": "2"}) || aws.ToString(out.ContentType) != "text/plain" {
			t.Fatalf("COPY: got metadata %v and content type %q", out.Metadata, aws.ToString(out.ContentType))
		}
		assertTags(t, ts, "copy", map[string]string{"t": "1"})

		// REPLACE onto the object itself.
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: bucket, Key: key, CopySource: aws.String(defaultBucket + "/object"),
			MetadataDirective: s3types.MetadataDirectiveReplace,
			ContentType:       aws.String("application/json"),
			Metadata:          map[string]string{"two": "new"},
		})
		ts.OK(err)
		if out := head("object"); !reflect.DeepEqual(out.Metadata, map[string]string{"two": "new"}) || aws.ToString(out.ContentType) != "application/json" {
			t.Fatalf("REPLACE: got metadata %v and content type %q", out.Metadata, aws.ToString(out.ContentType))
		}
		if got := ts.backendGetString(defaultBucket, "object", nil); got != body {
			t.Fatalf("REPLACE changed the contents: %d bytes, want %d", len(got), len(body))
		}
		// The tags have a directive of their own.
		assertTags(t, ts, "object", map[string]string{"t": "1"})

		// REPLACE without any metadata removes it all, and both directives at
		// once replace both.
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: bucket, Key: key, CopySource: aws.String(defaultBucket + "/object"),
			MetadataDirective: "replace", TaggingDirective: s3types.TaggingDirectiveReplace,
		})
		ts.OK(err)
		if out := head("object"); len(out.Metadata) != 0 {
			t.Fatalf("REPLACE without metadata: got %v", out.Metadata)
		}
		assertTags(t, ts, "object", map[string]string{})
		if got := ts.backendGetString(defaultBucket, "object", nil); got != body {
			t.Fatalf("REPLACE changed the contents: %d bytes, want %d", len(got), len(body))
		}
	})
}

// The headers that describe a copy are not metadata of the destination.
func TestCopyObjectDoesNotStoreCopyHeaders(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ts.backendPutString(defaultBucket, "src", map[string]string{"X-Amz-Meta-One": "1"}, "hello")
	etag := `"5d41402abc4b2a76b9719d911017c592"` // md5("hello")

	out, err := svc.CopyObject(context.TODO(), &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"),
		CopySourceIfMatch: aws.String(etag), MetadataDirective: s3types.MetadataDirectiveCopy, TaggingDirective: s3types.TaggingDirectiveCopy,
	})
	ts.OK(err)
	if aws.ToString(out.CopyObjectResult.ETag) != etag {
		t.Fatalf("got ETag %s, want %s", aws.ToString(out.CopyObjectResult.ETag), etag)
	}

	obj, err := ts.backend.HeadObject(defaultBucket, "dst")
	ts.OK(err)
	obj.Contents.Close()
	for k := range obj.Metadata {
		if strings.HasPrefix(k, "X-Amz-Copy-Source") || strings.HasSuffix(k, "-Directive") {
			t.Errorf("%s was stored as metadata of the destination: %v", k, obj.Metadata)
		}
	}
	if obj.Metadata["X-Amz-Meta-One"] != "1" {
		t.Errorf("the metadata of the source was not copied: %v", obj.Metadata)
	}
}

// In a versioned bucket, a copy reports the version it created and the
// version it read.
func TestCopyObjectVersionIDs(t *testing.T) {
	ts := newTestServer(t, withVersioning())
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	src, err := svc.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String("src"), Body: strings.NewReader("hello")})
	ts.OK(err)

	out, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"),
	})
	ts.OK(err)
	head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String("dst")})
	ts.OK(err)

	if aws.ToString(out.CopySourceVersionId) != aws.ToString(src.VersionId) {
		t.Errorf("x-amz-copy-source-version-id: got %q, want %q", aws.ToString(out.CopySourceVersionId), aws.ToString(src.VersionId))
	}
	if aws.ToString(out.VersionId) == "" || aws.ToString(out.VersionId) != aws.ToString(head.VersionId) {
		t.Errorf("x-amz-version-id: got %q, want the version of the destination %q", aws.ToString(out.VersionId), aws.ToString(head.VersionId))
	}
	if aws.ToString(out.VersionId) == aws.ToString(src.VersionId) {
		t.Errorf("x-amz-version-id is the version of the source")
	}

	// A source whose current version is a delete marker is gone.
	_, err = svc.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String("src")})
	ts.OK(err)
	_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("other"), CopySource: aws.String(defaultBucket + "/src"),
	})
	assertErrorStatus(t, "copy of a deleted source", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
}

// plainBackend implements Backend and none of the optional interfaces, like a
// backend that was written before they existed. It counts the objects that
// are written to it.
type plainBackend struct {
	gofakes3.Backend
	puts atomic.Int32
}

func (b *plainBackend) PutObject(bucket, key string, meta map[string]string, input io.Reader, size int64, conditions *gofakes3.PutConditions) (gofakes3.PutObjectResult, error) {
	b.puts.Add(1)
	return b.Backend.PutObject(bucket, key, meta, input, size, conditions)
}

// The Backend interface can change the tags of an object only by writing the
// object again with everything that was read of it. That undoes a PUT that
// arrives in between, and an ETag does not show one that has the same
// contents. For a backend that cannot change tags in place, tags are
// therefore read, and set by a PUT, but PutObjectTagging and
// DeleteObjectTagging are not implemented.
func TestObjectTaggingNeedsTaggingBackend(t *testing.T) {
	backend := &plainBackend{Backend: s3mem.New()}
	for name, implemented := range map[string]bool{
		"TaggingBackend":      implements[gofakes3.TaggingBackend](backend),
		"VersionedBackend":    implements[gofakes3.VersionedBackend](backend),
		"SnapshotCopyBackend": implements[gofakes3.SnapshotCopyBackend](backend),
	} {
		if implemented {
			t.Fatalf("plainBackend is a %s", name)
		}
	}
	ts := newTestServer(t, withBackend(backend))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket, key := aws.String(defaultBucket), aws.String("object")

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket: bucket, Key: key, Body: strings.NewReader("hello"), Metadata: map[string]string{"gen": "1"}, Tagging: aws.String("a=1"),
	})
	ts.OK(err)

	// The tags are read, with and without a version.
	for _, version := range []string{"", "null"} {
		tags, reported, err := getTags(ts, "object", version)
		if err != nil || reported != "" || !reflect.DeepEqual(tags, map[string]string{"a": "1"}) {
			t.Fatalf("GetObjectTagging of version %q answered with %v, version %q and %v", version, tags, reported, err)
		}
	}
	_, _, err = getTags(ts, "object", "3/VERSION")
	assertErrorStatus(t, "GetObjectTagging of a version", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
	_, _, err = getTags(ts, "missing", "")
	assertErrorStatus(t, "GetObjectTagging of a missing object", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)

	// They are not changed.
	puts := backend.puts.Load()
	for _, version := range []*string{nil, aws.String("null"), aws.String("3/VERSION")} {
		_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: version, Tagging: tagging("k", "v")})
		assertErrorStatus(t, "PutObjectTagging", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
		_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key, VersionId: version})
		assertErrorStatus(t, "DeleteObjectTagging", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
	}
	_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: aws.String("missing"), Tagging: tagging("k", "v")})
	assertErrorStatus(t, "PutObjectTagging of a missing object", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)

	if n := backend.puts.Load(); n != puts {
		t.Fatalf("the tagging requests wrote %d objects", n-puts)
	}
	head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
	ts.OK(err)
	if head.Metadata["gen"] != "1" || aws.ToInt32(head.TagCount) != 1 {
		t.Fatalf("got metadata %v and %d tags", head.Metadata, aws.ToInt32(head.TagCount))
	}
	assertTags(t, ts, "object", map[string]string{"a": "1"})
	if body := ts.backendGetString(defaultBucket, "object", nil); body != "hello" {
		t.Fatalf("the object is now %q", body)
	}
	if exists, _ := ts.backendObjectExists(defaultBucket, "missing"); exists {
		t.Fatal("a tagging request created the object")
	}

	// A PUT sets the tags, as it does with any backend.
	_, err = svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, Body: strings.NewReader("hello"), Tagging: aws.String("b=2")})
	ts.OK(err)
	assertTags(t, ts, "object", map[string]string{"b": "2"})
}

// implements reports whether a backend implements an optional interface.
func implements[T any](backend gofakes3.Backend) bool {
	_, ok := backend.(T)
	return ok
}

// mergingBackend merges the metadata of the previous object into every PUT, as
// the bundled backends did before. Other backends may still do so.
type mergingBackend struct {
	gofakes3.Backend
}

func (b *mergingBackend) PutObject(bucket, key string, meta map[string]string, input io.Reader, size int64, conditions *gofakes3.PutConditions) (gofakes3.PutObjectResult, error) {
	if err := gofakes3.MergeMetadata(b.Backend, bucket, key, meta); err != nil {
		return gofakes3.PutObjectResult{}, err
	}
	return b.Backend.PutObject(bucket, key, meta, input, size, conditions)
}

// CopyObject writes the destination with the PutObject above, as the bundled
// backends did.
func (b *mergingBackend) CopyObject(srcBucket, srcKey, dstBucket, dstKey string, meta map[string]string) (gofakes3.CopyObjectResult, error) {
	return gofakes3.CopyObject(b, srcBucket, srcKey, dstBucket, dstKey, meta)
}

// A copy sets the tags of its destination even when there are none, so that a
// backend which merges the previous metadata into a PUT does not keep the
// tags of the object that the copy replaces.
func TestCopyObjectTaggingMergingBackend(t *testing.T) {
	ts := newTestServer(t, withBackend(&mergingBackend{Backend: s3mem.New()}))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	put := func(key, tags string) {
		in := &s3.PutObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String(key), Body: strings.NewReader("hello")}
		if tags != "" {
			in.Tagging = aws.String(tags)
		}
		_, err := svc.PutObject(ctx, in)
		ts.OK(err)
	}
	put("tagged", "a=1")
	put("untagged", "")

	for _, tc := range []struct {
		name      string
		source    string
		directive s3types.TaggingDirective
		tagging   *string
		want      map[string]string
	}{
		{"REPLACE without tags", "tagged", s3types.TaggingDirectiveReplace, nil, map[string]string{}},
		{"REPLACE with tags", "tagged", s3types.TaggingDirectiveReplace, aws.String("b=2"), map[string]string{"b": "2"}},
		{"COPY from a source without tags", "untagged", "", nil, map[string]string{}},
		{"COPY from a source with tags", "tagged", "", nil, map[string]string{"a": "1"}},
	} {
		put("dst", "old=1")
		_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/" + tc.source),
			TaggingDirective: tc.directive, Tagging: tc.tagging,
		})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		assertTags(t, ts, "dst", tc.want)
	}
}

// lowercaseBackend returns the tags of an object under a metadata key in
// lower case, as a backend does that keeps header names the way a client or a
// proxy spelled them.
type lowercaseBackend struct {
	gofakes3.Backend
}

func lowerTaggingKey(obj *gofakes3.Object, err error) (*gofakes3.Object, error) {
	if err != nil {
		return obj, err
	}
	meta := make(map[string]string, len(obj.Metadata))
	for k, v := range obj.Metadata {
		if k == "X-Amz-Tagging" {
			k = "x-amz-tagging"
		}
		meta[k] = v
	}
	obj.Metadata = meta
	return obj, nil
}

func (b *lowercaseBackend) HeadObject(bucket, key string) (*gofakes3.Object, error) {
	return lowerTaggingKey(b.Backend.HeadObject(bucket, key))
}

func (b *lowercaseBackend) GetObject(bucket, key string, rnge *gofakes3.ObjectRangeRequest) (*gofakes3.Object, error) {
	return lowerTaggingKey(b.Backend.GetObject(bucket, key, rnge))
}

// The tags are found whatever the case of their metadata key: a response
// counts them and does not leak them as a header.
func TestObjectTaggingMetadataKeyCase(t *testing.T) {
	inner := s3mem.New()
	ts := newTestServer(t, withBackend(&lowercaseBackend{Backend: inner}))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("object"), Body: strings.NewReader("hello"), Tagging: aws.String("a=1&b=2"),
	})
	ts.OK(err)

	for _, method := range []string{"HEAD", "GET"} {
		res, _ := rawRequest(t, ts, method, "/"+defaultBucket+"/object", "", nil)
		if res.StatusCode != http.StatusOK {
			t.Fatalf("%s: got status %d", method, res.StatusCode)
		}
		if got := res.Header.Get("x-amz-tagging-count"); got != "2" {
			t.Errorf("%s: x-amz-tagging-count: got %q, want 2", method, got)
		}
		if got, ok := res.Header["X-Amz-Tagging"]; ok {
			t.Errorf("%s: the response has the tags as a header: %q", method, got)
		}
	}
	assertTags(t, ts, "object", map[string]string{"a": "1", "b": "2"})

	_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("copy"), CopySource: aws.String(defaultBucket + "/object"),
	})
	ts.OK(err)
	assertTags(t, ts, "copy", map[string]string{"a": "1", "b": "2"})

	// The copy is stored with one set of tags, not with one for each spelling
	// of the key.
	for _, key := range []string{"object", "copy"} {
		obj, err := inner.HeadObject(defaultBucket, key)
		ts.OK(err)
		var keys []string
		for k := range obj.Metadata {
			if strings.EqualFold(k, "X-Amz-Tagging") {
				keys = append(keys, k)
			}
		}
		if !reflect.DeepEqual(keys, []string{"X-Amz-Tagging"}) {
			t.Errorf("%s is stored with the tagging keys %v", key, keys)
		}
	}
}

// Metadata may hold the tags under more than one spelling of their key. The
// canonical key wins, as it does for GetObjectTagging, also when it is empty:
// the tags under another spelling are then neither counted nor shown.
func TestObjectTaggingTwoMetadataKeys(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()

	for _, tc := range []struct {
		name  string
		meta  map[string]string
		count string
		want  map[string]string
	}{
		{"canonical key without tags", map[string]string{"X-Amz-Tagging": "", "x-amz-tagging": "a=1"}, "", map[string]string{}},
		{"canonical key with tags", map[string]string{"X-Amz-Tagging": "a=1&b=2", "x-amz-tagging": ""}, "2", map[string]string{"a": "1", "b": "2"}},
		{"both keys with tags", map[string]string{"X-Amz-Tagging": "a=1", "x-amz-tagging": "b=2&c=3"}, "1", map[string]string{"a": "1"}},
		{"another spelling alone", map[string]string{"x-amz-tagging": "a=1"}, "1", map[string]string{"a": "1"}},
	} {
		ts.backendPutString(defaultBucket, "object", tc.meta, "hello")

		for _, method := range []string{"HEAD", "GET"} {
			res, _ := rawRequest(t, ts, method, "/"+defaultBucket+"/object", "", nil)
			if res.StatusCode != http.StatusOK {
				t.Fatalf("%s, %s: got status %d", tc.name, method, res.StatusCode)
			}
			if got := res.Header.Get("x-amz-tagging-count"); got != tc.count {
				t.Errorf("%s, %s: x-amz-tagging-count: got %q, want %q", tc.name, method, got, tc.count)
			}
			for name := range res.Header {
				if strings.EqualFold(name, "X-Amz-Tagging") {
					t.Errorf("%s, %s: the response has the tags as the header %s", tc.name, method, name)
				}
			}
		}
		assertTags(t, ts, "object", tc.want)
	}
}

// Tags are set on the version a request names, in place: no version is
// created, and none becomes the current one.
func TestObjectTaggingVersioned(t *testing.T) {
	ts := newTestServer(t, withVersioning())
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket, key := aws.String(defaultBucket), aws.String("object")

	put := func(body string) string {
		out, err := svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, Body: strings.NewReader(body)})
		ts.OK(err)
		// Writing a version again would give it another modification time.
		ts.Advance(time.Hour)
		return aws.ToString(out.VersionId)
	}
	v1, v2 := put("v1"), put("v2")
	versions := versionList(t, ts)
	if len(versions) != 2 {
		t.Fatalf("got %d versions, want 2: %v", len(versions), versions)
	}

	assertUnchanged := func(what string) {
		t.Helper()
		if got := versionList(t, ts); !reflect.DeepEqual(got, versions) {
			t.Fatalf("%s changed the versions:\nbefore: %v\nafter:  %v", what, versions, got)
		}
		for version, want := range map[string]string{"": "v2", v1: "v1", v2: "v2"} {
			in := &s3.GetObjectInput{Bucket: bucket, Key: key}
			if version != "" {
				in.VersionId = aws.String(version)
			}
			obj, err := svc.GetObject(ctx, in)
			ts.OK(err)
			body, err := io.ReadAll(obj.Body)
			obj.Body.Close()
			ts.OK(err)
			if string(body) != want {
				t.Fatalf("%s: version %q is now %q, want %q", what, version, body, want)
			}
		}
	}

	// The current version, by its ID.
	tagged, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String(v2), Tagging: tagging("k", "v2")})
	ts.OK(err)
	if aws.ToString(tagged.VersionId) != v2 {
		t.Fatalf("PutObjectTagging of v2 answered with version %q, want %q", aws.ToString(tagged.VersionId), v2)
	}
	assertUnchanged("PutObjectTagging of v2")
	assertVersionTags(t, ts, "object", v2, map[string]string{"k": "v2"})
	assertVersionTags(t, ts, "object", "", map[string]string{"k": "v2"})
	assertVersionTags(t, ts, "object", v1, map[string]string{})

	// An older version.
	tagged, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String(v1), Tagging: tagging("k", "v1", "old", "yes")})
	ts.OK(err)
	if aws.ToString(tagged.VersionId) != v1 {
		t.Fatalf("PutObjectTagging of v1 answered with version %q, want %q", aws.ToString(tagged.VersionId), v1)
	}
	assertUnchanged("PutObjectTagging of v1")
	assertVersionTags(t, ts, "object", v1, map[string]string{"k": "v1", "old": "yes"})
	assertVersionTags(t, ts, "object", v2, map[string]string{"k": "v2"})
	assertVersionTags(t, ts, "object", "", map[string]string{"k": "v2"})
	if _, version, err := getTags(ts, "object", v1); err != nil || version != v1 {
		t.Fatalf("GetObjectTagging of v1 answered with version %q and %v", version, err)
	}
	old, err := svc.GetObject(ctx, &s3.GetObjectInput{Bucket: bucket, Key: key, VersionId: aws.String(v1)})
	ts.OK(err)
	old.Body.Close()
	if n := aws.ToInt32(old.TagCount); n != 2 {
		t.Fatalf("x-amz-tagging-count of v1: got %d, want 2", n)
	}

	// Without a version, the current one.
	tagged, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("k", "current")})
	ts.OK(err)
	if aws.ToString(tagged.VersionId) != v2 {
		t.Fatalf("PutObjectTagging answered with version %q, want %q", aws.ToString(tagged.VersionId), v2)
	}
	assertUnchanged("PutObjectTagging")
	assertVersionTags(t, ts, "object", v2, map[string]string{"k": "current"})
	assertVersionTags(t, ts, "object", v1, map[string]string{"k": "v1", "old": "yes"})

	// Deleting the tags of the older version.
	deleted, err := svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String(v1)})
	ts.OK(err)
	if aws.ToString(deleted.VersionId) != v1 {
		t.Fatalf("DeleteObjectTagging of v1 answered with version %q, want %q", aws.ToString(deleted.VersionId), v1)
	}
	assertUnchanged("DeleteObjectTagging of v1")
	assertVersionTags(t, ts, "object", v1, map[string]string{})
	assertVersionTags(t, ts, "object", v2, map[string]string{"k": "current"})

	// The bucket was versioned from the start, so no object has a null
	// version; "null" is not another name for the current one.
	for _, version := range []string{"null", "3/NOSUCHVERSION"} {
		_, _, err = getTags(ts, "object", version)
		assertErrorStatus(t, "GetObjectTagging of "+version, err, gofakes3.ErrNoSuchVersion, http.StatusNotFound)
		_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String(version), Tagging: tagging("k", "v")})
		assertErrorStatus(t, "PutObjectTagging of "+version, err, gofakes3.ErrNoSuchVersion, http.StatusNotFound)
		_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String(version)})
		assertErrorStatus(t, "DeleteObjectTagging of "+version, err, gofakes3.ErrNoSuchVersion, http.StatusNotFound)
	}
	assertUnchanged("a request for a version that does not exist")
	assertVersionTags(t, ts, "object", v2, map[string]string{"k": "current"})
}

// The null version of an object is the one written while its bucket was not
// versioned. '?versionId=null' names it, whether or not it is current.
func TestObjectTaggingNullVersion(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket, key := aws.String(defaultBucket), aws.String("object")
	mem := ts.backend.(*s3mem.Backend)

	put := func(body string) string {
		out, err := svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, Body: strings.NewReader(body)})
		ts.OK(err)
		ts.Advance(time.Hour)
		return aws.ToString(out.VersionId)
	}
	putTags := func(version string, kv ...string) string {
		t.Helper()
		in := &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging(kv...)}
		if version != "" {
			in.VersionId = aws.String(version)
		}
		out, err := svc.PutObjectTagging(ctx, in)
		if err != nil {
			t.Fatalf("PutObjectTagging of version %q: %v", version, err)
		}
		return aws.ToString(out.VersionId)
	}

	// A bucket that was never versioned: the object is its null version, and
	// no version ID is reported.
	put("first")
	if version := putTags("null", "which", "first"); version != "" {
		t.Fatalf("in a bucket without versioning, PutObjectTagging answered with version %q", version)
	}
	if tags, version, err := getTags(ts, "object", "null"); err != nil || version != "" || !reflect.DeepEqual(tags, map[string]string{"which": "first"}) {
		t.Fatalf("in a bucket without versioning, GetObjectTagging answered with %v, version %q and %v", tags, version, err)
	}
	assertTags(t, ts, "object", map[string]string{"which": "first"})
	_, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String("3/NOSUCHVERSION"), Tagging: tagging("k", "v")})
	assertErrorStatus(t, "PutObjectTagging of a version in a bucket without versioning", err, gofakes3.ErrNoSuchVersion, http.StatusNotFound)

	// With versioning, the next PUT leaves the null version behind.
	ts.OK(mem.SetVersioningConfiguration(defaultBucket, gofakes3.VersioningConfiguration{Status: gofakes3.VersioningEnabled}))
	v2 := put("second")
	versions := versionList(t, ts)
	if len(versions) != 2 {
		t.Fatalf("got %d versions, want 2: %v", len(versions), versions)
	}

	if version := putTags("null", "which", "null"); version != "null" {
		t.Fatalf("PutObjectTagging of the null version answered with version %q", version)
	}
	if tags, version, err := getTags(ts, "object", "null"); err != nil || version != "null" || !reflect.DeepEqual(tags, map[string]string{"which": "null"}) {
		t.Fatalf("GetObjectTagging of the null version answered with %v, version %q and %v", tags, version, err)
	}
	if tags, version, err := getTags(ts, "object", ""); err != nil || version != v2 || len(tags) != 0 {
		t.Fatalf("GetObjectTagging answered with %v, version %q and %v", tags, version, err)
	}

	if version := putTags(v2, "which", "second"); version != v2 {
		t.Fatalf("PutObjectTagging of v2 answered with version %q", version)
	}
	assertVersionTags(t, ts, "object", "null", map[string]string{"which": "null"})

	deleted, err := svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String("null")})
	ts.OK(err)
	if aws.ToString(deleted.VersionId) != "null" {
		t.Fatalf("DeleteObjectTagging of the null version answered with version %q", aws.ToString(deleted.VersionId))
	}
	assertVersionTags(t, ts, "object", "null", map[string]string{})
	assertVersionTags(t, ts, "object", v2, map[string]string{"which": "second"})

	if got := versionList(t, ts); !reflect.DeepEqual(got, versions) {
		t.Fatalf("tagging changed the versions:\nbefore: %v\nafter:  %v", versions, got)
	}
	if body := ts.backendGetString(defaultBucket, "object", nil); body != "second" {
		t.Fatalf("the current version is now %q", body)
	}

	// With versioning suspended, a PUT writes the null version, which is then
	// the current one.
	ts.OK(mem.SetVersioningConfiguration(defaultBucket, gofakes3.VersioningConfiguration{Status: gofakes3.VersioningSuspended}))
	put("third")
	if version := putTags("", "which", "third"); version != "null" {
		t.Fatalf("PutObjectTagging of a current null version answered with version %q", version)
	}
	assertVersionTags(t, ts, "object", "null", map[string]string{"which": "third"})
	if body := ts.backendGetString(defaultBucket, "object", nil); body != "third" {
		t.Fatalf("the current version is now %q", body)
	}
}

// A delete marker has no tags. S3 answers a request that names one with 405.
func TestObjectTaggingDeleteMarker(t *testing.T) {
	ts := newTestServer(t, withVersioning())
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket, key := aws.String(defaultBucket), aws.String("object")

	v1, err := svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, Body: strings.NewReader("v1"), Tagging: aws.String("a=1")})
	ts.OK(err)
	marker, err := svc.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: bucket, Key: key})
	ts.OK(err)
	if !aws.ToBool(marker.DeleteMarker) || aws.ToString(marker.VersionId) == "" {
		t.Fatalf("DeleteObject did not create a delete marker: %+v", marker)
	}
	versions := versionList(t, ts)

	// The marker, by its ID.
	_, _, err = getTags(ts, "object", aws.ToString(marker.VersionId))
	assertErrorStatus(t, "GetObjectTagging of a delete marker", err, gofakes3.ErrMethodNotAllowed, http.StatusMethodNotAllowed)
	_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: marker.VersionId, Tagging: tagging("k", "v")})
	assertErrorStatus(t, "PutObjectTagging of a delete marker", err, gofakes3.ErrMethodNotAllowed, http.StatusMethodNotAllowed)
	_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key, VersionId: marker.VersionId})
	assertErrorStatus(t, "DeleteObjectTagging of a delete marker", err, gofakes3.ErrMethodNotAllowed, http.StatusMethodNotAllowed)

	// Without a version, the object is gone.
	_, _, err = getTags(ts, "object", "")
	assertErrorStatus(t, "GetObjectTagging of a deleted object", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
	_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("k", "v")})
	assertErrorStatus(t, "PutObjectTagging of a deleted object", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
	_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key})
	assertErrorStatus(t, "DeleteObjectTagging of a deleted object", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)

	// The version under the marker still has its tags and takes new ones.
	assertVersionTags(t, ts, "object", aws.ToString(v1.VersionId), map[string]string{"a": "1"})
	tagged, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: v1.VersionId, Tagging: tagging("b", "2")})
	ts.OK(err)
	if aws.ToString(tagged.VersionId) != aws.ToString(v1.VersionId) {
		t.Fatalf("PutObjectTagging of v1 answered with version %q", aws.ToString(tagged.VersionId))
	}
	assertVersionTags(t, ts, "object", aws.ToString(v1.VersionId), map[string]string{"b": "2"})

	if got := versionList(t, ts); !reflect.DeepEqual(got, versions) {
		t.Fatalf("tagging changed the versions:\nbefore: %v\nafter:  %v", versions, got)
	}
}

// versionedOnlyBackend has versions but cannot change tags in place.
type versionedOnlyBackend struct {
	gofakes3.Backend
	gofakes3.VersionedBackend
}

// With versions and without a TaggingBackend, the tags of every version are
// read, the null version included. They are not changed, and no version is
// added in an attempt to.
func TestObjectTaggingVersionedWithoutTaggingBackend(t *testing.T) {
	mem := s3mem.New()
	backend := &versionedOnlyBackend{Backend: mem, VersionedBackend: mem}
	if implements[gofakes3.TaggingBackend](backend) {
		t.Fatal("versionedOnlyBackend is a TaggingBackend")
	}
	ts := newTestServer(t, withBackend(backend))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket, key := aws.String(defaultBucket), aws.String("object")

	put := func(which string) string {
		out, err := svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, Body: strings.NewReader(which), Tagging: aws.String("which=" + which)})
		ts.OK(err)
		return aws.ToString(out.VersionId)
	}
	assertVersion := func(version, wantWhich, wantVersion string) {
		t.Helper()
		tags, reported, err := getTags(ts, "object", version)
		if err != nil || reported != wantVersion || !reflect.DeepEqual(tags, map[string]string{"which": wantWhich}) {
			t.Fatalf("GetObjectTagging of version %q answered with %v, version %q and %v; want %s and version %q",
				version, tags, reported, err, wantWhich, wantVersion)
		}
	}

	// A bucket without versioning: the object is its null version.
	put("first")
	assertVersion("", "first", "")
	assertVersion("null", "first", "")

	ts.OK(mem.SetVersioningConfiguration(defaultBucket, gofakes3.VersioningConfiguration{Status: gofakes3.VersioningEnabled}))
	v1, v2 := put("v1"), put("v2")
	assertVersion("", "v2", v2)
	assertVersion(v2, "v2", v2)
	assertVersion(v1, "v1", v1)
	assertVersion("null", "first", "null")
	_, _, err := getTags(ts, "object", "3/NOSUCHVERSION")
	assertErrorStatus(t, "GetObjectTagging of a missing version", err, gofakes3.ErrNoSuchVersion, http.StatusNotFound)

	versions := versionList(t, ts)
	for _, version := range []*string{nil, aws.String(v1), aws.String(v2), aws.String("null")} {
		_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: version, Tagging: tagging("k", "v")})
		assertErrorStatus(t, "PutObjectTagging", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
		_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key, VersionId: version})
		assertErrorStatus(t, "DeleteObjectTagging", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
	}
	if got := versionList(t, ts); !reflect.DeepEqual(got, versions) {
		t.Fatalf("the tagging requests changed the versions:\nbefore: %v\nafter:  %v", versions, got)
	}
	assertVersion("", "v2", v2)
	assertVersion(v1, "v1", v1)
	assertVersion("null", "first", "null")

	// A delete marker has no tags.
	marker, err := svc.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: bucket, Key: key})
	ts.OK(err)
	_, _, err = getTags(ts, "object", aws.ToString(marker.VersionId))
	assertErrorStatus(t, "GetObjectTagging of a delete marker", err, gofakes3.ErrMethodNotAllowed, http.StatusMethodNotAllowed)
	_, _, err = getTags(ts, "object", "")
	assertErrorStatus(t, "GetObjectTagging of a deleted object", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
	assertVersion(v2, "v2", v2)
}

// interleavingBackend runs a function once in the middle of a request: after
// the next read of an object and before the next change of its tags.
type interleavingBackend struct {
	gofakes3.Backend
	gofakes3.TaggingBackend
	next atomic.Pointer[func()]
}

func (b *interleavingBackend) interleave() {
	if f := b.next.Swap(nil); f != nil {
		(*f)()
	}
}

func (b *interleavingBackend) HeadObject(bucket, key string) (*gofakes3.Object, error) {
	obj, err := b.Backend.HeadObject(bucket, key)
	b.interleave()
	return obj, err
}

func (b *interleavingBackend) GetObject(bucket, key string, rnge *gofakes3.ObjectRangeRequest) (*gofakes3.Object, error) {
	obj, err := b.Backend.GetObject(bucket, key, rnge)
	b.interleave()
	return obj, err
}

func (b *interleavingBackend) SetObjectTagging(bucket, key string, versionID gofakes3.VersionID, tags string) (gofakes3.VersionID, error) {
	b.interleave()
	return b.TaggingBackend.SetObjectTagging(bucket, key, versionID, tags)
}

// A PUT that arrives in the middle of a tagging request wins as a whole. If it
// has the same contents and other metadata, the ETag does not change: tagging
// must not take that object for the one it read and store the metadata it read
// with it. If it has shorter contents, tagging must not come up short reading
// the file it found.
func TestObjectTaggingInterleavedPut(t *testing.T) {
	for _, bc := range createAllBackends(t) {
		t.Run(bc.name, func(t *testing.T) {
			if bc.cleanup != nil {
				defer bc.cleanup()
			}
			tb, ok := bc.backend.(gofakes3.TaggingBackend)
			if !ok {
				t.Fatal("not a TaggingBackend")
			}
			backend := &interleavingBackend{Backend: bc.backend, TaggingBackend: tb}
			ts := newBackendServer(t, bc, backend)
			defer ts.Close()
			svc := ts.s3Client()
			ctx := context.TODO()

			const first = "contents of the first object"
			put := func(gen, body string) {
				meta := map[string]string{"X-Amz-Meta-Gen": gen, "X-Amz-Tagging": "old=" + gen}
				ts.OKAll(bc.backend.PutObject(defaultBucket, "object", meta, strings.NewReader(body), int64(len(body)), nil))
			}

			for _, second := range []struct{ name, body string }{
				{"the same contents", first},
				{"shorter contents", "short"},
				{"longer contents", first + ", and more"},
			} {
				for _, step := range []struct {
					name string
					do   func() error
					want map[string]string
				}{
					{"PutObjectTagging", func() error {
						_, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: aws.String(defaultBucket), Key: aws.String("object"), Tagging: tagging("k", "v")})
						return err
					}, map[string]string{"k": "v"}},
					{"DeleteObjectTagging", func() error {
						_, err := svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: aws.String(defaultBucket), Key: aws.String("object")})
						return err
					}, map[string]string{}},
				} {
					what := step.name + " with a PUT of " + second.name

					put("first", first)
					concurrent := func() { put("second", second.body) }
					backend.next.Store(&concurrent)

					if err := step.do(); err != nil {
						t.Fatalf("%s: %v", what, err)
					}
					if backend.next.Load() != nil {
						t.Fatalf("%s neither read the object nor changed its tags", what)
					}

					head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String("object")})
					ts.OK(err)
					if head.Metadata["gen"] != "second" {
						t.Fatalf("%s brought back the metadata of the object it read: %v", what, head.Metadata)
					}
					assertTags(t, ts, "object", step.want)
					if body := ts.backendGetString(defaultBucket, "object", nil); body != second.body {
						t.Fatalf("%s left the contents %q, want %q", what, body, second.body)
					}
				}
			}
		})
	}
}

// Objects are written and tagged at the same time. Tagging must not fail
// when the contents change under it, and must not undo a PUT.
func TestObjectTaggingConcurrentPut(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		const (
			// PUTs to make, and tagging requests to see next to them at least.
			// If the tagging requests are slow to start, more PUTs are made.
			rounds    = 40
			minTagged = 10
			maxRounds = 50 * rounds
		)

		svc := ts.s3Client()
		ctx := context.TODO()
		bucket, key := aws.String(defaultBucket), aws.String("object")

		// Two PUTs of the same contents with other metadata, then two of
		// contents with another length, and so on.
		bodies := []string{strings.Repeat("long contents ", 4096), "short"}
		put := func(i int) string {
			body := bodies[i/2%2]
			_, err := svc.PutObject(ctx, &s3.PutObjectInput{
				Bucket: bucket, Key: key, Body: strings.NewReader(body), Metadata: map[string]string{"gen": strconv.Itoa(i)},
			})
			ts.OK(err)
			return body
		}
		put(0)

		var (
			tagged  atomic.Int32
			tagErr  error
			stop    = make(chan struct{})
			stopped = make(chan struct{})
		)
		go func() {
			defer close(stopped)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				var err error
				if i%3 == 2 {
					_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key})
				} else {
					_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("n", strconv.Itoa(i))})
				}
				if err != nil {
					tagErr = fmt.Errorf("tagging request %d: %w", i, err)
					return
				}
				tagged.Add(1)
			}
		}()
		var once sync.Once
		finish := func() { once.Do(func() { close(stop) }); <-stopped }
		defer finish()

		failed := func() bool {
			select {
			case <-stopped:
				return true
			default:
				return false
			}
		}
		for i := 1; (i <= rounds || tagged.Load() < minTagged) && i <= maxRounds && !failed(); i++ {
			body := put(i)

			// Nothing else writes the object, so it is the one just written.
			obj, err := svc.GetObject(ctx, &s3.GetObjectInput{Bucket: bucket, Key: key})
			ts.OK(err)
			got, err := io.ReadAll(obj.Body)
			obj.Body.Close()
			ts.OK(err)
			if string(got) != body {
				t.Fatalf("round %d: the object has %d bytes, want %d", i, len(got), len(body))
			}
			if obj.Metadata["gen"] != strconv.Itoa(i) {
				t.Fatalf("round %d: tagging brought back the metadata %v", i, obj.Metadata)
			}
		}

		finish()
		if tagErr != nil {
			t.Fatal(tagErr)
		}
		if n := tagged.Load(); n < minTagged {
			t.Fatalf("only %d tagging requests ran next to the PUTs", n)
		}
	})
}

// errInjected is the error of a write that faultFs fails.
var errInjected = errors.New("injected write error")

// faultFs is an afero.Fs that counts how often a file is opened and, when
// told to, fails every write or every rename, as a full disk does.
type faultFs struct {
	afero.Fs

	failWrites  atomic.Bool
	failRenames atomic.Bool

	readOpens  atomic.Int32
	writeOpens atomic.Int32
}

func (fs *faultFs) Open(name string) (afero.File, error) {
	fs.readOpens.Add(1)
	return fs.Fs.Open(name)
}

func (fs *faultFs) Create(name string) (afero.File, error) {
	fs.writeOpens.Add(1)
	f, err := fs.Fs.Create(name)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: f, fs: fs}, nil
}

func (fs *faultFs) OpenFile(name string, flag int, perm os.FileMode) (afero.File, error) {
	if flag&(os.O_WRONLY|os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_TRUNC) == 0 {
		fs.readOpens.Add(1)
		return fs.Fs.OpenFile(name, flag, perm)
	}
	fs.writeOpens.Add(1)
	f, err := fs.Fs.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: f, fs: fs}, nil
}

func (fs *faultFs) Rename(oldname, newname string) error {
	if fs.failRenames.Load() {
		return errInjected
	}
	return fs.Fs.Rename(oldname, newname)
}

// faultFile is a file of a faultFs that was opened for writing. By then, the
// file system has created or truncated it.
type faultFile struct {
	afero.File
	fs *faultFs
}

func (f *faultFile) Write(p []byte) (int, error) {
	if f.fs.failWrites.Load() {
		return 0, errInjected
	}
	return f.File.Write(p)
}

func (f *faultFile) WriteAt(p []byte, off int64) (int, error) {
	if f.fs.failWrites.Load() {
		return 0, errInjected
	}
	return f.File.WriteAt(p, off)
}

func (f *faultFile) WriteString(s string) (int, error) {
	if f.fs.failWrites.Load() {
		return 0, errInjected
	}
	return f.File.WriteString(s)
}

// faultyAferoBackend is an s3afero backend on the OS file system whose file
// systems for contents and for metadata can be made to fail.
type faultyAferoBackend struct {
	name    string
	backend gofakes3.Backend
	data    *faultFs
	meta    *faultFs
	dataDir string
	metaDir string
}

func (b faultyAferoBackend) newServer(t *testing.T) *testServer {
	t.Helper()
	if b.name == "single" {
		return newTestServer(t, withBackend(b.backend), withoutInitialBuckets())
	}
	return newTestServer(t, withBackend(b.backend))
}

func faultyAferoBackends(t *testing.T) []faultyAferoBackend {
	t.Helper()

	newFs := func() (*faultFs, string) {
		dir := t.TempDir()
		fs, err := s3afero.FsPath(dir, 0)
		if err != nil {
			t.Fatal(err)
		}
		return &faultFs{Fs: fs}, dir
	}

	singleData, singleDataDir := newFs()
	singleMeta, singleMetaDir := newFs()
	single, err := s3afero.SingleBucket(defaultBucket, singleData, singleMeta)
	if err != nil {
		t.Fatal(err)
	}

	multiData, multiDataDir := newFs()
	multiMeta, multiMetaDir := newFs()
	multi, err := s3afero.MultiBucket(multiData, s3afero.MultiWithMetaFs(multiMeta))
	if err != nil {
		t.Fatal(err)
	}

	return []faultyAferoBackend{
		{"single", single, singleData, singleMeta, singleDataDir, singleMetaDir},
		{"multi", multi, multiData, multiMeta, multiDataDir, multiMetaDir},
	}
}

// assertNoTempFiles checks that the backend has left none of the files it
// writes before it renames them into place.
func (b faultyAferoBackend) assertNoTempFiles(t *testing.T) {
	t.Helper()
	for _, dir := range []string{b.dataDir, b.metaDir} {
		err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".tmp") {
				t.Errorf("%s was left behind", path)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// A PUT that fails leaves the object that was there: its contents, its
// metadata and its tags. Writing over the file of the object would have
// destroyed it by then.
func TestPutObjectAferoFailedWrite(t *testing.T) {
	for _, fault := range []struct {
		name string
		flag func(b faultyAferoBackend) *atomic.Bool
	}{
		{"write of the contents", func(b faultyAferoBackend) *atomic.Bool { return &b.data.failWrites }},
		{"rename of the contents", func(b faultyAferoBackend) *atomic.Bool { return &b.data.failRenames }},
	} {
		for _, b := range faultyAferoBackends(t) {
			t.Run(b.name+"/"+fault.name, func(t *testing.T) {
				failing := fault.flag(b)
				ts := b.newServer(t)
				defer ts.Close()
				svc := ts.s3Client()
				ctx := context.TODO()
				bucket, key := aws.String(defaultBucket), aws.String("dir/object")
				body := strings.Repeat("contents ", 1000)

				_, err := svc.PutObject(ctx, &s3.PutObjectInput{
					Bucket: bucket, Key: key, Body: strings.NewReader(body), Metadata: map[string]string{"gen": "1"}, Tagging: aws.String("old=1"),
				})
				ts.OK(err)
				ts.backendPutString(defaultBucket, "src", nil, "source")
				headBefore, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
				ts.OK(err)

				failing.Store(true)
				_, putErr := svc.PutObject(ctx, &s3.PutObjectInput{
					Bucket: bucket, Key: key, Body: strings.NewReader("replacement"), Metadata: map[string]string{"gen": "2"},
				}, noRetry)
				_, copyErr := svc.CopyObject(ctx, &s3.CopyObjectInput{
					Bucket: bucket, Key: key, CopySource: aws.String(defaultBucket + "/src"),
				}, noRetry)
				failing.Store(false)

				assertErrorStatus(t, "PutObject", putErr, gofakes3.ErrInternal, http.StatusInternalServerError)
				assertErrorStatus(t, "CopyObject", copyErr, gofakes3.ErrInternal, http.StatusInternalServerError)

				if got := ts.backendGetString(defaultBucket, "dir/object", nil); got != body {
					t.Fatalf("the object has %d bytes, want %d", len(got), len(body))
				}
				assertTags(t, ts, "dir/object", map[string]string{"old": "1"})
				head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
				ts.OK(err)
				if !reflect.DeepEqual(head.Metadata, headBefore.Metadata) || aws.ToString(head.ETag) != aws.ToString(headBefore.ETag) {
					t.Fatalf("the failed write changed the object:\nbefore: %+v\nafter:  %+v", headBefore, head)
				}
				b.assertNoTempFiles(t)

				// Only the two objects are listed.
				list, err := svc.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: bucket})
				ts.OK(err)
				var keys []string
				for _, item := range list.Contents {
					keys = append(keys, aws.ToString(item.Key))
				}
				sort.Strings(keys)
				if !reflect.DeepEqual(keys, []string{"dir/object", "src"}) {
					t.Fatalf("the bucket lists %v", keys)
				}

				// Once the file system works again, so does the PUT.
				_, err = svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: key, Body: strings.NewReader("replacement")})
				ts.OK(err)
				if got := ts.backendGetString(defaultBucket, "dir/object", nil); got != "replacement" {
					t.Fatalf("the object is %q", got)
				}
				b.assertNoTempFiles(t)
			})
		}
	}
}

// On a file system, writing an object again starts by truncating its file. A
// write that fails after that has destroyed the object, so tagging must not
// write the contents at all, and does not need to read them either.
func TestObjectTaggingAferoDoesNotTouchContents(t *testing.T) {
	for _, b := range faultyAferoBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			ts := b.newServer(t)
			defer ts.Close()
			svc := ts.s3Client()
			ctx := context.TODO()
			bucket, key := aws.String(defaultBucket), aws.String("dir/object")
			body := strings.Repeat("contents ", 1000)

			_, err := svc.PutObject(ctx, &s3.PutObjectInput{
				Bucket: bucket, Key: key, Body: strings.NewReader(body), Metadata: map[string]string{"gen": "1"}, Tagging: aws.String("old=1"),
			})
			ts.OK(err)
			// The first read of an object finds out how precise the modification
			// times of the file system are, with a file of its own.
			_, err = svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
			ts.OK(err)
			listedBefore := listedObject(t, ts, "dir/object")
			time.Sleep(20 * time.Millisecond)

			b.data.readOpens.Store(0)
			b.data.writeOpens.Store(0)
			b.data.failWrites.Store(true)
			b.data.failRenames.Store(true)

			_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("k", "v")}, noRetry)
			if err != nil {
				t.Errorf("PutObjectTagging: %v", err)
			}
			tags, _, err := getTags(ts, "dir/object", "")
			if err != nil || !reflect.DeepEqual(tags, map[string]string{"k": "v"}) {
				t.Errorf("GetObjectTagging: got %v and %v", tags, err)
			}
			_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key}, noRetry)
			if err != nil {
				t.Errorf("DeleteObjectTagging: %v", err)
			}
			_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("new", "1")}, noRetry)
			if err != nil {
				t.Errorf("PutObjectTagging: %v", err)
			}

			b.data.failWrites.Store(false)
			b.data.failRenames.Store(false)
			if n := b.data.writeOpens.Load(); n != 0 {
				t.Errorf("tagging opened a file of the contents for writing %d times", n)
			}
			if n := b.data.readOpens.Load(); n != 0 {
				t.Errorf("tagging opened a file of the contents for reading %d times", n)
			}

			if got := ts.backendGetString(defaultBucket, "dir/object", nil); got != body {
				t.Fatalf("the object has %d bytes, want %d", len(got), len(body))
			}
			assertTags(t, ts, "dir/object", map[string]string{"new": "1"})
			head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
			ts.OK(err)
			if head.Metadata["gen"] != "1" || aws.ToString(head.ETag) != `"`+hashMD5Bytes([]byte(body)).Hex()+`"` {
				t.Fatalf("got metadata %v and ETag %s", head.Metadata, aws.ToString(head.ETag))
			}
			listed := listedObject(t, ts, "dir/object")
			if !listed.LastModified.Equal(listedBefore.LastModified.Time) || listed.ETag != listedBefore.ETag || listed.Size != listedBefore.Size {
				t.Fatalf("tagging changed the listing:\nbefore: %+v\nafter:  %+v", listedBefore, listed)
			}
		})
	}
}

// The tags are part of the metadata file of an object. A write of it that
// fails must leave the object as it was: its contents, its metadata and the
// tags it had.
func TestObjectTaggingAferoFailedWrite(t *testing.T) {
	for _, fault := range []struct {
		name string
		flag func(fs *faultFs) *atomic.Bool
	}{
		{"write", func(fs *faultFs) *atomic.Bool { return &fs.failWrites }},
		{"rename", func(fs *faultFs) *atomic.Bool { return &fs.failRenames }},
	} {
		for _, b := range faultyAferoBackends(t) {
			t.Run(b.name+"/"+fault.name, func(t *testing.T) {
				failing := fault.flag(b.meta)
				ts := b.newServer(t)
				defer ts.Close()
				svc := ts.s3Client()
				ctx := context.TODO()
				bucket, key := aws.String(defaultBucket), aws.String("dir/object")
				body := strings.Repeat("contents ", 1000)

				_, err := svc.PutObject(ctx, &s3.PutObjectInput{
					Bucket: bucket, Key: key, Body: strings.NewReader(body), Metadata: map[string]string{"gen": "1"}, Tagging: aws.String("old=1"),
				})
				ts.OK(err)
				headBefore, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
				ts.OK(err)

				failing.Store(true)
				_, putErr := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("new", "1")}, noRetry)
				_, deleteErr := svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key}, noRetry)
				failing.Store(false)

				assertErrorStatus(t, "PutObjectTagging", putErr, gofakes3.ErrInternal, http.StatusInternalServerError)
				assertErrorStatus(t, "DeleteObjectTagging", deleteErr, gofakes3.ErrInternal, http.StatusInternalServerError)

				if got := ts.backendGetString(defaultBucket, "dir/object", nil); got != body {
					t.Fatalf("the object has %d bytes, want %d", len(got), len(body))
				}
				assertTags(t, ts, "dir/object", map[string]string{"old": "1"})
				head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: key})
				ts.OK(err)
				if !reflect.DeepEqual(head.Metadata, headBefore.Metadata) || aws.ToString(head.ETag) != aws.ToString(headBefore.ETag) || aws.ToInt32(head.TagCount) != 1 {
					t.Fatalf("the failed write changed the object:\nbefore: %+v\nafter:  %+v", headBefore, head)
				}

				// Nothing of the failed write is left behind.
				ts.OK(filepath.WalkDir(b.metaDir, func(path string, d os.DirEntry, err error) error {
					if err == nil && !d.IsDir() && strings.Contains(d.Name(), ".tmp") {
						t.Errorf("the failed write left %s behind", path)
					}
					return err
				}))

				// Once the file system works again, so does tagging.
				_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, Tagging: tagging("new", "1")})
				ts.OK(err)
				assertTags(t, ts, "dir/object", map[string]string{"new": "1"})
			})
		}
	}
}
