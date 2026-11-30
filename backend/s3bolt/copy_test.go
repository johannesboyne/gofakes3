package s3bolt

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
)

func TestCopyObjectSnapshot(t *testing.T) {
	db, clock := taggingTestBackend(t)
	if err := db.CreateBucket("other"); err != nil {
		t.Fatal(err)
	}
	body := strings.Repeat("contents of the source ", 50000)
	srcMeta := map[string]string{"X-Amz-Meta-Gen": "src", "X-Amz-Tagging": "a=1"}
	putObject(t, db, "src", body, srcMeta)
	src, err := db.HeadObject("b", "src")
	if err != nil {
		t.Fatal(err)
	}

	read := func(bucket, key string) (string, *gofakes3.Object) {
		t.Helper()
		obj, err := db.GetObject(bucket, key, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := io.ReadAll(obj.Contents)
		return string(got), obj
	}

	// The source is shown once, as it is, and what Prepare returns is the
	// metadata of the destination.
	type shown struct {
		size int64
		etag string
		meta map[string]string
	}
	var prepared []shown
	request := func(bucket, dst string) gofakes3.CopyRequest {
		return gofakes3.CopyRequest{
			SrcBucket: "b", SrcKey: "src", DstBucket: bucket, DstKey: dst,
			Prepare: func(src *gofakes3.Object) (map[string]string, error) {
				// The hash is only good for as long as the copy runs.
				prepared = append(prepared, shown{src.Size, gofakes3.FormatETag(src.Hash), src.Metadata})
				return map[string]string{"X-Amz-Meta-Gen": "dst"}, nil
			},
		}
	}

	clock.Advance(time.Hour)
	result, srcVersion, dstVersion, err := db.CopyObjectSnapshot(request("other", "dst"))
	if err != nil {
		t.Fatal(err)
	}
	if srcVersion != "" || dstVersion != "" {
		t.Fatalf("got the versions %q and %q", srcVersion, dstVersion)
	}
	if want := []shown{{int64(len(body)), gofakes3.FormatETag(src.Hash), srcMeta}}; !reflect.DeepEqual(prepared, want) {
		t.Fatalf("Prepare was called with %+v", prepared)
	}
	if got, dst := read("other", "dst"); got != body || !reflect.DeepEqual(dst.Metadata, map[string]string{"X-Amz-Meta-Gen": "dst"}) || !reflect.DeepEqual(dst.Hash, src.Hash) {
		t.Fatalf("copied %d bytes with the metadata %v", len(got), dst.Metadata)
	}
	if result.ETag != gofakes3.FormatETag(src.Hash) || !result.LastModified.Equal(clock.Now()) {
		t.Fatalf("got the ETag %s and the time %s", result.ETag, result.LastModified)
	}

	// Onto itself, with a checksum.
	req := request("b", "src")
	req.ChecksumHeader = "X-Amz-Checksum-Sha256"
	if _, _, _, err := db.CopyObjectSnapshot(req); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(body))
	want := map[string]string{"X-Amz-Meta-Gen": "dst", "X-Amz-Checksum-Sha256": base64.StdEncoding.EncodeToString(sum[:])}
	if got, obj := read("b", "src"); got != body || !reflect.DeepEqual(obj.Metadata, want) {
		t.Fatalf("copied %d bytes onto the object itself, with the metadata %v", len(got), obj.Metadata)
	}

	// A copy that Prepare ends stores nothing.
	refused := errors.New("refused")
	req = request("b", "refused")
	req.Prepare = func(*gofakes3.Object) (map[string]string, error) { return nil, refused }
	if _, _, _, err := db.CopyObjectSnapshot(req); !errors.Is(err, refused) {
		t.Fatalf("got %v, want the error of Prepare", err)
	}
	if _, err := db.HeadObject("b", "refused"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("the copy that was refused created the destination: %v", err)
	}

	// The conditions on the destination.
	ifNoneMatch, err := gofakes3.ParseWriteConditions(http.Header{"If-None-Match": {"*"}})
	if err != nil {
		t.Fatal(err)
	}
	req = request("other", "dst")
	req.Dest = ifNoneMatch
	if _, _, _, err := db.CopyObjectSnapshot(req); !gofakes3.HasErrorCode(err, gofakes3.ErrPreconditionFailed) {
		t.Fatalf("copy onto a destination that exists: expected PreconditionFailed, got %v", err)
	}
	req = request("other", "created")
	req.Dest = ifNoneMatch
	if _, _, _, err := db.CopyObjectSnapshot(req); err != nil {
		t.Fatal(err)
	}

	// What is not there.
	for name, tc := range map[string]struct {
		req  gofakes3.CopyRequest
		code gofakes3.ErrorCode
	}{
		"a missing source":             {gofakes3.CopyRequest{SrcBucket: "b", SrcKey: "missing", DstBucket: "b", DstKey: "x"}, gofakes3.ErrNoSuchKey},
		"a missing source bucket":      {gofakes3.CopyRequest{SrcBucket: "missing", SrcKey: "src", DstBucket: "b", DstKey: "x"}, gofakes3.ErrNoSuchBucket},
		"a missing destination bucket": {gofakes3.CopyRequest{SrcBucket: "b", SrcKey: "src", DstBucket: "missing", DstKey: "x"}, gofakes3.ErrNoSuchBucket},
	} {
		tc.req.Prepare = func(*gofakes3.Object) (map[string]string, error) { return map[string]string{}, nil }
		if _, _, _, err := db.CopyObjectSnapshot(tc.req); !gofakes3.HasErrorCode(err, tc.code) {
			t.Errorf("copy of %s: expected %s, got %v", name, tc.code, err)
		}
	}
	if _, err := db.HeadObject("b", "x"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("a copy that failed created the destination: %v", err)
	}
}
