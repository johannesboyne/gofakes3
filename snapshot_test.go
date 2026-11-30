package gofakes3_test

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
)

// Every bundled backend copies from a snapshot of the source.
func TestBundledBackendsImplementSnapshotCopy(t *testing.T) {
	for _, bc := range createAllBackends(t) {
		if bc.cleanup != nil {
			defer bc.cleanup()
		}
		if !implements[gofakes3.SnapshotCopyBackend](bc.backend) {
			t.Errorf("%s does not implement gofakes3.SnapshotCopyBackend", bc.name)
		}
	}
}

// generations writes one object over and over. Every write has contents of
// the same size that consist of one letter, and that letter as metadata and
// as a tag, so that what is read of the object shows whether all of it comes
// from the same write.
type generations struct {
	t    *testing.T
	ts   *testServer
	key  string
	size int

	writes  atomic.Int32
	err     error
	stop    chan struct{}
	stopped chan struct{}
	once    sync.Once
}

func writeGenerations(t *testing.T, ts *testServer, key string, size int) *generations {
	t.Helper()
	g := &generations{t: t, ts: ts, key: key, size: size, stop: make(chan struct{}), stopped: make(chan struct{})}
	if err := g.put(0); err != nil {
		t.Fatal(err)
	}

	go func() {
		defer close(g.stopped)
		for gen := 1; ; gen++ {
			select {
			case <-g.stop:
				return
			default:
			}
			if err := g.put(gen); err != nil {
				g.err = fmt.Errorf("write %d: %w", gen, err)
				return
			}
			g.writes.Add(1)
		}
	}()
	return g
}

func (g *generations) put(gen int) error {
	letter := string(rune('a' + gen%26))
	_, err := g.ts.s3Client().PutObject(context.TODO(), &s3.PutObjectInput{
		Bucket:   aws.String(defaultBucket),
		Key:      aws.String(g.key),
		Body:     strings.NewReader(strings.Repeat(letter, g.size)),
		Metadata: map[string]string{"gen": letter},
		Tagging:  aws.String("gen=" + letter),
	})
	return err
}

// failed reports whether the writes have ended, which they only do on their
// own when one of them fails.
func (g *generations) failed() bool {
	select {
	case <-g.stopped:
		return true
	default:
		return false
	}
}

// finish ends the writes and fails the test if one of them failed, or if
// fewer than min were made next to what the test did.
func (g *generations) finish(min int32) {
	g.t.Helper()
	g.close()
	if g.err != nil {
		g.t.Fatal(g.err)
	}
	if n := g.writes.Load(); n < min {
		g.t.Fatalf("only %d writes were made next to the requests", n)
	}
}

func (g *generations) close() {
	g.once.Do(func() { close(g.stop) })
	<-g.stopped
}

// assertOneGeneration checks that an object is the result of one write: its
// contents are one letter, its metadata and its tag name that letter, and its
// ETag is the hash of its contents. It returns the ETag.
func (g *generations) assertOneGeneration(what, key string) string {
	g.t.Helper()
	svc := g.ts.s3Client()
	ctx := context.TODO()

	obj, err := svc.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String(key)})
	if err != nil {
		g.t.Fatalf("%s: %v", what, err)
	}
	body, err := io.ReadAll(obj.Body)
	obj.Body.Close()
	if err != nil {
		g.t.Fatalf("%s: reading the contents: %v", what, err)
	}
	if len(body) != g.size {
		g.t.Fatalf("%s: the object has %d bytes, want %d", what, len(body), g.size)
	}

	letter := string(body[:1])
	if n := strings.Count(string(body), letter); n != g.size {
		g.t.Fatalf("%s: the contents are of more than one write: %d of %d bytes are %q", what, n, g.size, letter)
	}
	if obj.Metadata["gen"] != letter {
		g.t.Fatalf("%s: the contents are %q and the metadata is %v", what, letter, obj.Metadata)
	}
	etag := `"` + hashMD5Bytes(body).Hex() + `"`
	if aws.ToString(obj.ETag) != etag {
		g.t.Fatalf("%s: the contents are %q with the ETag %s, but the object has the ETag %s", what, letter, etag, aws.ToString(obj.ETag))
	}
	return etag
}

// An object that is read while it is replaced is the old object or the new
// one, with the metadata and the ETag of the same. On a file system, writing
// over the file of an object gives a reader that has it open a part of each.
func TestGetObjectWhileReplaced(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		const (
			size      = 256 << 10
			rounds    = 40
			minWrites = 5
			maxRounds = 50 * rounds
		)

		g := writeGenerations(t, ts, "object", size)
		defer g.close()

		for i := 1; (i <= rounds || g.writes.Load() < minWrites) && i <= maxRounds && !g.failed(); i++ {
			g.assertOneGeneration(fmt.Sprintf("read %d", i), "object")
		}
		g.finish(minWrites)
	})
}

// A copy takes the contents, the metadata, the tags and the ETag of its
// source from one object, also when the source is replaced at the same time.
func TestCopyObjectWhileSourceReplaced(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		const (
			size      = 256 << 10
			rounds    = 25
			minWrites = 5
			maxRounds = 50 * rounds
		)

		svc := ts.s3Client()
		ctx := context.TODO()
		g := writeGenerations(t, ts, "src", size)
		defer g.close()

		for i := 1; (i <= rounds || g.writes.Load() < minWrites) && i <= maxRounds && !g.failed(); i++ {
			out, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
				Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"),
			})
			if err != nil {
				t.Fatalf("copy %d: %v", i, err)
			}

			// Nothing else writes the destination.
			what := fmt.Sprintf("copy %d", i)
			etag := g.assertOneGeneration(what, "dst")
			if aws.ToString(out.CopyObjectResult.ETag) != etag {
				t.Fatalf("%s answered with the ETag %s, and the destination has %s", what, aws.ToString(out.CopyObjectResult.ETag), etag)
			}
			tags, _, err := getTags(ts, "dst", "")
			ts.OK(err)
			body := ts.backendGetString(defaultBucket, "dst", nil)
			if tags["gen"] != body[:1] {
				t.Fatalf("%s: the contents are %q and the tags are %v", what, body[:1], tags)
			}
		}
		g.finish(minWrites)
	})
}

// prepareHookBackend runs a function in the middle of a copy: after the
// backend has read the source and shown it to the server, and before it
// stores the destination.
type prepareHookBackend struct {
	gofakes3.Backend
	gofakes3.SnapshotCopyBackend
	afterPrepare func()
	prepared     atomic.Int32
}

func (b *prepareHookBackend) CopyObjectSnapshot(req gofakes3.CopyRequest) (gofakes3.CopyObjectResult, gofakes3.VersionID, gofakes3.VersionID, error) {
	prepare := req.Prepare
	req.Prepare = func(src *gofakes3.Object) (map[string]string, error) {
		meta, err := prepare(src)
		b.prepared.Add(1)
		if b.afterPrepare != nil {
			b.afterPrepare()
		}
		return meta, err
	}
	return b.SnapshotCopyBackend.CopyObjectSnapshot(req)
}

// The object that a copy checks and takes the metadata from is the object
// whose contents it copies. s3mem does not hold its lock in between, so a PUT
// can be placed there.
func TestCopyObjectSnapshot(t *testing.T) {
	mem := s3mem.New()
	backend := &prepareHookBackend{Backend: mem, SnapshotCopyBackend: mem}
	ts := newTestServer(t, withBackend(backend))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	const body = "original 0"
	original := map[string]string{"X-Amz-Meta-Gen": "original", "X-Amz-Tagging": "gen=original"}
	backend.afterPrepare = func() {
		// The same length as the original, and other contents.
		meta := map[string]string{"X-Amz-Meta-Gen": "replaced", "X-Amz-Tagging": "gen=replaced"}
		ts.OKAll(mem.PutObject(defaultBucket, "src", meta, strings.NewReader("replaced 1"), 10, nil))
	}

	for _, tc := range []struct {
		name string
		in   s3.CopyObjectInput
	}{
		{"plain", s3.CopyObjectInput{}},
		{"conditional on the source", s3.CopyObjectInput{CopySourceIfMatch: aws.String(`"` + hashMD5Bytes([]byte(body)).Hex() + `"`)}},
		{"conditional on the destination", s3.CopyObjectInput{IfNoneMatch: aws.String("*")}},
	} {
		ts.OKAll(mem.PutObject(defaultBucket, "src", original, strings.NewReader(body), int64(len(body)), nil))
		ts.OKAll(mem.DeleteObject(defaultBucket, "dst"))
		backend.prepared.Store(0)

		in := tc.in
		in.Bucket, in.Key, in.CopySource = aws.String(defaultBucket), aws.String("dst"), aws.String(defaultBucket+"/src")
		out, err := svc.CopyObject(ctx, &in)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if n := backend.prepared.Load(); n != 1 {
			t.Errorf("%s: the source was shown to the server %d times, want once", tc.name, n)
		}
		if got := ts.backendGetString(defaultBucket, "src", nil); got != "replaced 1" {
			t.Fatalf("%s: the source was not replaced in the middle of the copy: %q", tc.name, got)
		}

		// All of the destination is the object that was there when the copy
		// read it.
		if got := ts.backendGetString(defaultBucket, "dst", nil); got != body {
			t.Errorf("%s: copied the contents %q, want %q", tc.name, got, body)
		}
		assertTags(t, ts, "dst", map[string]string{"gen": "original"})
		head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String("dst")})
		ts.OK(err)
		if head.Metadata["gen"] != "original" {
			t.Errorf("%s: copied the metadata %v", tc.name, head.Metadata)
		}
		wantETag := `"` + hashMD5Bytes([]byte(body)).Hex() + `"`
		if aws.ToString(out.CopyObjectResult.ETag) != wantETag || aws.ToString(head.ETag) != wantETag {
			t.Errorf("%s: got ETag %s in the response and %s on the destination, want %s",
				tc.name, aws.ToString(out.CopyObjectResult.ETag), aws.ToString(head.ETag), wantETag)
		}
	}
}

// A copy that the conditions of the request rule out stores nothing, and the
// conditions on the destination are those of the moment it is stored.
func TestCopyObjectSnapshotConditions(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		svc := ts.s3Client()
		ctx := context.TODO()
		ts.backendPutString(defaultBucket, "src", map[string]string{"X-Amz-Meta-Gen": "src"}, "source")
		ts.backendPutString(defaultBucket, "dst", map[string]string{"X-Amz-Meta-Gen": "dst"}, "destination")
		srcETag := `"` + hashMD5Bytes([]byte("source")).Hex() + `"`
		dstETag := `"` + hashMD5Bytes([]byte("destination")).Hex() + `"`

		copyTo := func(key string, in s3.CopyObjectInput) error {
			in.Bucket, in.Key, in.CopySource = aws.String(defaultBucket), aws.String(key), aws.String(defaultBucket+"/src")
			_, err := svc.CopyObject(ctx, &in)
			return err
		}

		for _, tc := range []struct {
			name   string
			key    string
			in     s3.CopyObjectInput
			code   gofakes3.ErrorCode
			status int
		}{
			{"If-None-Match on a destination that exists", "dst", s3.CopyObjectInput{IfNoneMatch: aws.String("*")}, gofakes3.ErrPreconditionFailed, http.StatusPreconditionFailed},
			{"If-Match with another ETag", "dst", s3.CopyObjectInput{IfMatch: aws.String(srcETag)}, gofakes3.ErrPreconditionFailed, http.StatusPreconditionFailed},
			{"If-Match on a destination that does not exist", "new", s3.CopyObjectInput{IfMatch: aws.String(dstETag)}, gofakes3.ErrNoSuchKey, http.StatusNotFound},
			{"x-amz-copy-source-if-match with another ETag", "dst", s3.CopyObjectInput{CopySourceIfMatch: aws.String(dstETag)}, gofakes3.ErrPreconditionFailed, http.StatusPreconditionFailed},
			{"x-amz-copy-source-if-none-match with the ETag", "dst", s3.CopyObjectInput{CopySourceIfNoneMatch: aws.String(srcETag)}, gofakes3.ErrPreconditionFailed, http.StatusPreconditionFailed},
		} {
			assertErrorStatus(t, tc.name, copyTo(tc.key, tc.in), tc.code, tc.status)
			if got := ts.backendGetString(defaultBucket, "dst", nil); got != "destination" {
				t.Fatalf("%s: the destination is now %q", tc.name, got)
			}
			if exists, _ := ts.backendObjectExists(defaultBucket, "new"); exists {
				t.Fatalf("%s created the destination", tc.name)
			}
		}

		_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/missing"),
		})
		assertErrorStatus(t, "copy of a missing source", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String("no-such-bucket/src"),
		})
		assertErrorStatus(t, "copy from a missing bucket", err, gofakes3.ErrNoSuchBucket, http.StatusNotFound)
		if got := ts.backendGetString(defaultBucket, "dst", nil); got != "destination" {
			t.Fatalf("a copy that failed changed the destination to %q", got)
		}

		// Conditions that hold.
		ts.OK(copyTo("dst", s3.CopyObjectInput{IfMatch: aws.String(dstETag), CopySourceIfMatch: aws.String(srcETag)}))
		if got := ts.backendGetString(defaultBucket, "dst", nil); got != "source" {
			t.Fatalf("the destination is %q after the copy", got)
		}
		ts.OK(copyTo("new", s3.CopyObjectInput{IfNoneMatch: aws.String("*")}))
		if got := ts.backendGetString(defaultBucket, "new", nil); got != "source" {
			t.Fatalf("the new destination is %q after the copy", got)
		}
	})
}

// nativeCopyBackend is not a SnapshotCopyBackend and has a CopyObject of its
// own, as a backend does that copies inside the store it fronts.
type nativeCopyBackend struct {
	gofakes3.Backend
	copies atomic.Int32
	// fail, if set, is what CopyObject and CopyObjectConditional return.
	fail error
}

func (b *nativeCopyBackend) CopyObject(srcBucket, srcKey, dstBucket, dstKey string, meta map[string]string) (gofakes3.CopyObjectResult, error) {
	b.copies.Add(1)
	if b.fail != nil {
		return gofakes3.CopyObjectResult{}, b.fail
	}
	return gofakes3.CopyObject(b.Backend, srcBucket, srcKey, dstBucket, dstKey, meta)
}

// conditionalCopyBackend checks the conditions on the destination of a copy
// itself as well.
type conditionalCopyBackend struct {
	nativeCopyBackend
	conditionalCopies atomic.Int32
}

func (b *conditionalCopyBackend) PutObjectConditional(bucket, key string, meta map[string]string, input io.Reader, size int64, conditions *gofakes3.WriteConditions) (gofakes3.PutObjectResult, error) {
	return gofakes3.PutObjectResult{}, gofakes3.ErrNotImplemented
}

func (b *conditionalCopyBackend) CopyObjectConditional(srcBucket, srcKey, dstBucket, dstKey string, meta map[string]string, conditions *gofakes3.WriteConditions) (gofakes3.CopyObjectResult, error) {
	b.conditionalCopies.Add(1)
	if b.fail != nil {
		return gofakes3.CopyObjectResult{}, b.fail
	}
	return gofakes3.CopyObject(b.Backend, srcBucket, srcKey, dstBucket, dstKey, meta)
}

// A backend that is not a SnapshotCopyBackend copies with its own CopyObject,
// or CopyObjectConditional: the server does not read the object and write it
// again in its place.
func TestCopyObjectNative(t *testing.T) {
	refused := gofakes3.ErrorMessage(gofakes3.ErrInvalidArgument, "the backend refused the copy")

	t.Run("CopyObject", func(t *testing.T) {
		backend := &nativeCopyBackend{Backend: s3mem.New()}
		for name, implemented := range map[string]bool{
			"SnapshotCopyBackend":     implements[gofakes3.SnapshotCopyBackend](backend),
			"ConditionalWriteBackend": implements[gofakes3.ConditionalWriteBackend](backend),
		} {
			if implemented {
				t.Fatalf("nativeCopyBackend is a %s", name)
			}
		}
		ts := newTestServer(t, withBackend(backend))
		defer ts.Close()
		svc := ts.s3Client()
		ctx := context.TODO()
		ts.backendPutString(defaultBucket, "src", map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": "a=1"}, "hello")

		// The backend copies, with the metadata that the server made of the
		// request and the source.
		out, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"),
			TaggingDirective: s3types.TaggingDirectiveReplace, Tagging: aws.String("b=2"),
		})
		ts.OK(err)
		if n := backend.copies.Load(); n != 1 {
			t.Fatalf("CopyObject of the backend was called %d times, want once", n)
		}
		if aws.ToString(out.CopyObjectResult.ETag) != `"`+hashMD5Bytes([]byte("hello")).Hex()+`"` {
			t.Fatalf("got ETag %s", aws.ToString(out.CopyObjectResult.ETag))
		}
		if got := ts.backendGetString(defaultBucket, "dst", nil); got != "hello" {
			t.Fatalf("copied the contents %q", got)
		}
		assertTags(t, ts, "dst", map[string]string{"b": "2"})
		head, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String("dst")})
		ts.OK(err)
		if !reflect.DeepEqual(head.Metadata, map[string]string{"one": "1"}) {
			t.Fatalf("copied the metadata %v", head.Metadata)
		}

		// With conditions on the destination that the backend does not check,
		// the server checks them first.
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"), IfNoneMatch: aws.String("*"),
		})
		assertErrorStatus(t, "copy onto a destination that exists", err, gofakes3.ErrPreconditionFailed, http.StatusPreconditionFailed)
		if n := backend.copies.Load(); n != 1 {
			t.Fatalf("CopyObject of the backend was called for a copy that the conditions rule out")
		}
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("other"), CopySource: aws.String(defaultBucket + "/src"), IfNoneMatch: aws.String("*"),
		})
		ts.OK(err)
		if n := backend.copies.Load(); n != 2 {
			t.Fatalf("CopyObject of the backend was called %d times, want twice", n)
		}

		// What the backend answers is what the client gets.
		backend.fail = refused
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("refused"), CopySource: aws.String(defaultBucket + "/src"),
		})
		assertErrorStatus(t, "copy that the backend refuses", err, gofakes3.ErrInvalidArgument, http.StatusBadRequest)
		if !strings.Contains(err.Error(), "the backend refused the copy") {
			t.Fatalf("got the message of %v", err)
		}
		if n := backend.copies.Load(); n != 3 {
			t.Fatalf("CopyObject of the backend was called %d times, want three times", n)
		}
		if exists, _ := ts.backendObjectExists(defaultBucket, "refused"); exists {
			t.Fatal("the server wrote the destination itself")
		}
	})

	t.Run("CopyObjectConditional", func(t *testing.T) {
		backend := &conditionalCopyBackend{nativeCopyBackend: nativeCopyBackend{Backend: s3mem.New()}}
		if !implements[gofakes3.ConditionalWriteBackend](backend) || implements[gofakes3.SnapshotCopyBackend](backend) {
			t.Fatal("conditionalCopyBackend is not a ConditionalWriteBackend, or is a SnapshotCopyBackend")
		}
		ts := newTestServer(t, withBackend(backend))
		defer ts.Close()
		svc := ts.s3Client()
		ctx := context.TODO()
		ts.backendPutString(defaultBucket, "src", nil, "hello")

		// Conditions on the destination go to the backend.
		_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"), IfNoneMatch: aws.String("*"),
		})
		ts.OK(err)
		if conditional, plain := backend.conditionalCopies.Load(), backend.copies.Load(); conditional != 1 || plain != 0 {
			t.Fatalf("the backend was called %d times with conditions and %d times without, want 1 and 0", conditional, plain)
		}
		if got := ts.backendGetString(defaultBucket, "dst", nil); got != "hello" {
			t.Fatalf("copied the contents %q", got)
		}

		// Without conditions, CopyObject is called.
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"),
		})
		ts.OK(err)
		if conditional, plain := backend.conditionalCopies.Load(), backend.copies.Load(); conditional != 1 || plain != 1 {
			t.Fatalf("the backend was called %d times with conditions and %d times without, want 1 and 1", conditional, plain)
		}

		backend.fail = refused
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("refused"), CopySource: aws.String(defaultBucket + "/src"), IfNoneMatch: aws.String("*"),
		})
		assertErrorStatus(t, "conditional copy that the backend refuses", err, gofakes3.ErrInvalidArgument, http.StatusBadRequest)
		if !strings.Contains(err.Error(), "the backend refused the copy") {
			t.Fatalf("got the message of %v", err)
		}
		if conditional, plain := backend.conditionalCopies.Load(), backend.copies.Load(); conditional != 2 || plain != 1 {
			t.Fatalf("the backend was called %d times with conditions and %d times without, want 2 and 1", conditional, plain)
		}
		if exists, _ := ts.backendObjectExists(defaultBucket, "refused"); exists {
			t.Fatal("the server wrote the destination itself")
		}
	})
}

// Cache-Control, Content-Language and Expires are metadata of an object like
// Content-Type is.
func TestObjectCachingHeaders(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	expires := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("object"), Body: strings.NewReader("hello"),
		CacheControl: aws.String("max-age=60"), ContentLanguage: aws.String("de"), Expires: aws.Time(expires),
	})
	ts.OK(err)

	for _, method := range []string{"HEAD", "GET"} {
		res, _ := rawRequest(t, ts, method, "/"+defaultBucket+"/object", "", nil)
		for name, want := range map[string]string{
			"Cache-Control":    "max-age=60",
			"Content-Language": "de",
			"Expires":          expires.Format(http.TimeFormat),
		} {
			if got := res.Header.Get(name); got != want {
				t.Errorf("%s: %s: got %q, want %q", method, name, got, want)
			}
		}
	}

	// A response-* parameter still overrides what is stored.
	res, _ := rawRequest(t, ts, "GET", "/"+defaultBucket+"/object?response-cache-control=no-store", "", nil)
	if got := res.Header.Get("Cache-Control"); got != "no-store" {
		t.Errorf("with response-cache-control: got %q", got)
	}
}

func crc32Base64(body string) string {
	sum := make([]byte, 4)
	binary.BigEndian.PutUint32(sum, crc32.ChecksumIEEE([]byte(body)))
	return base64.StdEncoding.EncodeToString(sum)
}

func sha256Base64(body string) string {
	sum := sha256.Sum256([]byte(body))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// x-amz-metadata-directive REPLACE takes Cache-Control from the request, and
// x-amz-checksum-algorithm has the copy store a checksum of that kind in
// place of the checksum of the source.
func TestCopyObjectChecksumAlgorithm(t *testing.T) {
	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		svc := ts.s3Client()
		ctx := context.TODO()
		bucket := aws.String(defaultBucket)
		body := strings.Repeat("contents with a checksum ", 400)

		_, err := svc.PutObject(ctx, &s3.PutObjectInput{
			Bucket: bucket, Key: aws.String("src"), Body: strings.NewReader(body),
			ChecksumAlgorithm: s3types.ChecksumAlgorithmCrc32,
			CacheControl:      aws.String("no-cache"), ContentLanguage: aws.String("de"),
			Metadata: map[string]string{"one": "1"},
		})
		ts.OK(err)

		head := func(key string) *s3.HeadObjectOutput {
			t.Helper()
			out, err := svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: bucket, Key: aws.String(key), ChecksumMode: s3types.ChecksumModeEnabled})
			ts.OK(err)
			return out
		}
		// The SDK checks the contents it reads against the checksum of the
		// response.
		read := func(key string) string {
			t.Helper()
			out, err := svc.GetObject(ctx, &s3.GetObjectInput{Bucket: bucket, Key: aws.String(key), ChecksumMode: s3types.ChecksumModeEnabled})
			ts.OK(err)
			got, err := io.ReadAll(out.Body)
			out.Body.Close()
			if err != nil {
				t.Fatalf("reading %s: %v", key, err)
			}
			return string(got)
		}

		if out := head("src"); aws.ToString(out.ChecksumCRC32) != crc32Base64(body) {
			t.Fatalf("the source has the CRC32 %q, want %q", aws.ToString(out.ChecksumCRC32), crc32Base64(body))
		}

		// COPY: everything of the source, including inherited checksum in XML result.
		copyResp, err := svc.CopyObject(ctx, &s3.CopyObjectInput{Bucket: bucket, Key: aws.String("copy"), CopySource: aws.String(defaultBucket + "/src")})
		ts.OK(err)
		if aws.ToString(copyResp.CopyObjectResult.ChecksumCRC32) != crc32Base64(body) {
			t.Fatalf("COPY CopyObjectResult.ChecksumCRC32 = %q, want %q",
				aws.ToString(copyResp.CopyObjectResult.ChecksumCRC32), crc32Base64(body))
		}
		out := head("copy")
		if aws.ToString(out.ChecksumCRC32) != crc32Base64(body) || aws.ToString(out.CacheControl) != "no-cache" || aws.ToString(out.ContentLanguage) != "de" {
			t.Fatalf("COPY: got CRC32 %q, Cache-Control %q and Content-Language %q",
				aws.ToString(out.ChecksumCRC32), aws.ToString(out.CacheControl), aws.ToString(out.ContentLanguage))
		}
		if got := read("copy"); got != body {
			t.Fatalf("COPY: read %d bytes, want %d", len(got), len(body))
		}

		// REPLACE with a Cache-Control of the request and another checksum.
		copyOut, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: bucket, Key: aws.String("replaced"), CopySource: aws.String(defaultBucket + "/src"),
			MetadataDirective: s3types.MetadataDirectiveReplace, CacheControl: aws.String("max-age=60"),
			ChecksumAlgorithm: s3types.ChecksumAlgorithmSha256,
		})
		ts.OK(err)
		if aws.ToString(copyOut.CopyObjectResult.ChecksumSHA256) != sha256Base64(body) {
			t.Fatalf("REPLACE CopyObjectResult.ChecksumSHA256 = %q, want %q",
				aws.ToString(copyOut.CopyObjectResult.ChecksumSHA256), sha256Base64(body))
		}
		out = head("replaced")
		if aws.ToString(out.CacheControl) != "max-age=60" || out.ContentLanguage != nil || len(out.Metadata) != 0 {
			t.Fatalf("REPLACE: got Cache-Control %q, Content-Language %q and metadata %v",
				aws.ToString(out.CacheControl), aws.ToString(out.ContentLanguage), out.Metadata)
		}
		if aws.ToString(out.ChecksumSHA256) != sha256Base64(body) || out.ChecksumCRC32 != nil {
			t.Fatalf("REPLACE: got SHA256 %q and CRC32 %q, want %q and none",
				aws.ToString(out.ChecksumSHA256), aws.ToString(out.ChecksumCRC32), sha256Base64(body))
		}
		if got := read("replaced"); got != body {
			t.Fatalf("REPLACE: read %d bytes, want %d", len(got), len(body))
		}
		res, _ := rawRequest(t, ts, "HEAD", "/"+defaultBucket+"/replaced", "", nil)
		for name := range res.Header {
			if strings.EqualFold(name, "X-Amz-Checksum-Algorithm") || strings.EqualFold(name, "X-Amz-Checksum-Crc32") {
				t.Errorf("REPLACE: the destination has the header %s", name)
			}
		}

		// The same onto the object itself, which keeps the rest of its metadata.
		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: bucket, Key: aws.String("src"), CopySource: aws.String(defaultBucket + "/src"),
			ChecksumAlgorithm: s3types.ChecksumAlgorithmSha256,
		})
		ts.OK(err)
		out = head("src")
		if aws.ToString(out.ChecksumSHA256) != sha256Base64(body) || out.ChecksumCRC32 != nil ||
			aws.ToString(out.CacheControl) != "no-cache" || out.Metadata["one"] != "1" {
			t.Fatalf("onto itself: got SHA256 %q, CRC32 %q, Cache-Control %q and metadata %v",
				aws.ToString(out.ChecksumSHA256), aws.ToString(out.ChecksumCRC32), aws.ToString(out.CacheControl), out.Metadata)
		}
		if got := read("src"); got != body {
			t.Fatalf("onto itself: read %d bytes, want %d", len(got), len(body))
		}

		_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: bucket, Key: aws.String("unknown"), CopySource: aws.String(defaultBucket + "/src"), ChecksumAlgorithm: "MD5",
		})
		assertErrorStatus(t, "unknown x-amz-checksum-algorithm", err, gofakes3.ErrInvalidArgument, http.StatusBadRequest)
		if exists, _ := ts.backendObjectExists(defaultBucket, "unknown"); exists {
			t.Fatal("a copy with an unknown checksum algorithm created the destination")
		}
	})
}

// A backend that copies natively cannot compute a requested checksum algorithm
// because the copied bytes do not pass through the HTTP handler, so the
// request is rejected with 501 before mutating the destination.
func TestCopyObjectNativeChecksumAlgorithm(t *testing.T) {
	backend := &nativeCopyBackend{Backend: s3mem.New()}
	ts := newTestServer(t, withBackend(backend))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	_, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("src"), Body: strings.NewReader("hello"), ChecksumAlgorithm: s3types.ChecksumAlgorithmCrc32,
	})
	ts.OK(err)
	_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"), ChecksumAlgorithm: s3types.ChecksumAlgorithmSha256,
	})
	assertErrorStatus(t, "native copy with x-amz-checksum-algorithm", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
	if exists, _ := ts.backendObjectExists(defaultBucket, "dst"); exists {
		t.Fatal("unsupported checksum copy created destination")
	}
}

type embeddedMemCopyOverride struct {
	*s3mem.Backend
	copyCalls int
	condCalls int
}

func (b *embeddedMemCopyOverride) CopyObject(srcBucket, srcKey, dstBucket, dstKey string, meta map[string]string) (gofakes3.CopyObjectResult, error) {
	b.copyCalls++
	return gofakes3.CopyObjectResult{}, gofakes3.ErrNotImplemented
}

func (b *embeddedMemCopyOverride) PutObjectConditional(bucket, key string, meta map[string]string, input io.Reader, size int64, conditions *gofakes3.WriteConditions) (gofakes3.PutObjectResult, error) {
	return b.Backend.PutObject(bucket, key, meta, input, size, nil)
}

func (b *embeddedMemCopyOverride) CopyObjectConditional(srcBucket, srcKey, dstBucket, dstKey string, meta map[string]string, conditions *gofakes3.WriteConditions) (gofakes3.CopyObjectResult, error) {
	b.condCalls++
	return gofakes3.CopyObjectResult{}, gofakes3.ErrNotImplemented
}

// Embedding a concrete SnapshotCopyBackend (such as *s3mem.Backend) and
// overriding CopyObject or CopyObjectConditional must still invoke the
// overrides rather than inheriting CopyObjectSnapshot.
func TestCopyObjectConcreteEmbeddedOverride(t *testing.T) {
	backend := &embeddedMemCopyOverride{Backend: s3mem.New()}
	ts := newTestServer(t, withBackend(backend))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	ts.backendPutString(defaultBucket, "src", nil, "hello")

	_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("dst1"), CopySource: aws.String(defaultBucket + "/src"),
	})
	assertErrorStatus(t, "embedded override CopyObject", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)

	_, err = svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("dst2"), CopySource: aws.String(defaultBucket + "/src"),
		IfNoneMatch: aws.String("*"),
	})
	assertErrorStatus(t, "embedded override CopyObjectConditional", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)

	if backend.copyCalls != 1 || backend.condCalls != 1 {
		t.Fatalf("expected 1 CopyObject and 1 CopyObjectConditional call, got %d and %d", backend.copyCalls, backend.condCalls)
	}
}

type embeddedMemSnapshotOverride struct {
	*s3mem.Backend
	snapshotCalls int
}

func (b *embeddedMemSnapshotOverride) CopyObjectSnapshot(req gofakes3.CopyRequest) (gofakes3.CopyObjectResult, gofakes3.VersionID, gofakes3.VersionID, error) {
	b.snapshotCalls++
	return gofakes3.CopyObjectResult{}, "", "", gofakes3.ErrNotImplemented
}

// Embedding a concrete SnapshotCopyBackend and declaring a custom
// CopyObjectSnapshot override must still invoke that override.
func TestCopyObjectConcreteEmbeddedSnapshotOverride(t *testing.T) {
	backend := &embeddedMemSnapshotOverride{Backend: s3mem.New()}
	ts := newTestServer(t, withBackend(backend))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	ts.backendPutString(defaultBucket, "src", nil, "hello")
	_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(defaultBucket + "/src"),
	})
	assertErrorStatus(t, "embedded snapshot override", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
	if backend.snapshotCalls != 1 {
		t.Fatalf("expected 1 CopyObjectSnapshot call, got %d", backend.snapshotCalls)
	}
}

// Version-pinned CopyObject is not implemented and must fail with 501 rather
// than silently copying the current version.
func TestCopyObjectVersionPinnedNotImplemented(t *testing.T) {
	ts := newTestServer(t, withVersioning())
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	v1, err := svc.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String("src"), Body: strings.NewReader("v1"),
	})
	ts.OK(err)

	for _, src := range []string{
		defaultBucket + "/src?versionId=null",
		defaultBucket + "/src?versionId=" + aws.ToString(v1.VersionId),
	} {
		_, err := svc.CopyObject(ctx, &s3.CopyObjectInput{
			Bucket: aws.String(defaultBucket), Key: aws.String("dst"), CopySource: aws.String(src),
		})
		assertErrorStatus(t, "version-pinned copy "+src, err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
	}
	if exists, _ := ts.backendObjectExists(defaultBucket, "dst"); exists {
		t.Fatal("version-pinned copy created destination")
	}
}
