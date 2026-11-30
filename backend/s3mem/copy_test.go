package s3mem

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/johannesboyne/gofakes3"
)

func TestCopyObjectSnapshot(t *testing.T) {
	db, _ := taggingTestBackend(t)
	if err := db.CreateBucket("other"); err != nil {
		t.Fatal(err)
	}
	srcMeta := map[string]string{"X-Amz-Meta-Gen": "src", "X-Amz-Tagging": "a=1"}
	putVersion(t, db, "src", "contents", srcMeta)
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
		body, _ := io.ReadAll(obj.Contents)
		return string(body), obj
	}

	// The source is shown once, as it is, and what Prepare returns is the
	// metadata of the destination. Prepare runs without the lock: it can use
	// the backend.
	var prepared []*gofakes3.Object
	request := func(bucket, dst string) gofakes3.CopyRequest {
		return gofakes3.CopyRequest{
			SrcBucket: "b", SrcKey: "src", DstBucket: bucket, DstKey: dst,
			Prepare: func(src *gofakes3.Object) (map[string]string, error) {
				prepared = append(prepared, src)
				if _, err := db.HeadObject("b", "src"); err != nil {
					return nil, err
				}
				return map[string]string{"X-Amz-Meta-Gen": "dst"}, nil
			},
		}
	}
	result, srcVersion, dstVersion, err := db.CopyObjectSnapshot(request("other", "dst"))
	if err != nil {
		t.Fatal(err)
	}
	if srcVersion != "" || dstVersion != "" {
		t.Fatalf("in buckets without versioning, got the versions %q and %q", srcVersion, dstVersion)
	}
	if len(prepared) != 1 || prepared[0].Size != 8 || !reflect.DeepEqual(prepared[0].Hash, src.Hash) || !reflect.DeepEqual(prepared[0].Metadata, srcMeta) || prepared[0].VersionID != "" {
		t.Fatalf("Prepare was called %d times, with %+v", len(prepared), prepared)
	}
	if body, dst := read("other", "dst"); body != "contents" || !reflect.DeepEqual(dst.Metadata, map[string]string{"X-Amz-Meta-Gen": "dst"}) || !reflect.DeepEqual(dst.Hash, src.Hash) {
		t.Fatalf("copied %q with the metadata %v", body, dst.Metadata)
	}
	if result.ETag != gofakes3.FormatETag(src.Hash) {
		t.Fatalf("got the ETag %s", result.ETag)
	}

	// Onto itself, with a checksum.
	req := request("b", "src")
	req.ChecksumHeader = "X-Amz-Checksum-Sha256"
	if _, _, _, err := db.CopyObjectSnapshot(req); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("contents"))
	want := map[string]string{"X-Amz-Meta-Gen": "dst", "X-Amz-Checksum-Sha256": base64.StdEncoding.EncodeToString(sum[:])}
	if body, obj := read("b", "src"); body != "contents" || !reflect.DeepEqual(obj.Metadata, want) {
		t.Fatalf("copied %q onto the object itself, with the metadata %v", body, obj.Metadata)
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

// A copy reports the version it read and the version it created, as S3 names
// them.
func TestCopyObjectSnapshotVersions(t *testing.T) {
	db, _ := taggingTestBackend(t)
	prepare := func(*gofakes3.Object) (map[string]string, error) { return map[string]string{}, nil }
	copyTo := func(dst string) (src, created gofakes3.VersionID) {
		t.Helper()
		_, src, created, err := db.CopyObjectSnapshot(gofakes3.CopyRequest{SrcBucket: "b", SrcKey: "src", DstBucket: "b", DstKey: dst, Prepare: prepare})
		if err != nil {
			t.Fatal(err)
		}
		return src, created
	}

	// The source is a null version.
	putVersion(t, db, "src", "null version", nil)
	setVersioning(t, db, gofakes3.VersioningEnabled)
	src, created := copyTo("dst")
	if src != "null" || created == "" || created == "null" {
		t.Fatalf("got the versions %q and %q", src, created)
	}
	assertVersion(t, db, "dst", created, "null version", created)

	// The source has an ID. Every copy is a version of the destination.
	v2 := putVersion(t, db, "src", strings.Repeat("v2", 1000), nil)
	src, second := copyTo("dst")
	if src != v2 || second == created || second == v2 {
		t.Fatalf("got the versions %q and %q", src, second)
	}
	assertVersion(t, db, "dst", "", strings.Repeat("v2", 1000), second)
	assertVersion(t, db, "dst", created, "null version", created)

	// A source whose current version is a delete marker is gone.
	if _, err := db.DeleteObject("b", "src"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := db.CopyObjectSnapshot(gofakes3.CopyRequest{SrcBucket: "b", SrcKey: "src", DstBucket: "b", DstKey: "dst", Prepare: prepare}); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("copy of a deleted source: %v", err)
	}

	// With versioning suspended, the copy is the null version.
	putVersion(t, db, "src", "v3", nil)
	setVersioning(t, db, gofakes3.VersioningSuspended)
	if _, created := copyTo("dst"); created != "null" {
		t.Fatalf("with versioning suspended, the copy is reported with the version ID %q", created)
	}
	assertVersion(t, db, "dst", "null", "v3", "null")
	assertVersion(t, db, "dst", second, strings.Repeat("v2", 1000), second)
}
