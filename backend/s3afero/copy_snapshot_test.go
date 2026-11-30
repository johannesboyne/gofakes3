package s3afero

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/johannesboyne/gofakes3"
)

func (b taggingBackend) snapshotCopy(t *testing.T) gofakes3.SnapshotCopyBackend {
	t.Helper()
	scb, ok := b.Backend.(gofakes3.SnapshotCopyBackend)
	if !ok {
		t.Fatal("not a SnapshotCopyBackend")
	}
	return scb
}

func TestCopyObjectSnapshot(t *testing.T) {
	for _, b := range taggingBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			scb := b.snapshotCopy(t)
			body := strings.Repeat("contents of the source ", 50000)
			srcMeta := map[string]string{"X-Amz-Meta-Gen": "src", "X-Amz-Tagging": "a=1"}
			b.put(t, "dir/src", body, srcMeta)
			_, src := b.get(t, "dir/src")

			// The source is shown once, as it is, and what Prepare returns is
			// the metadata of the destination.
			var prepared []*gofakes3.Object
			request := func(dst string) gofakes3.CopyRequest {
				return gofakes3.CopyRequest{
					SrcBucket: "test", SrcKey: "dir/src", DstBucket: "test", DstKey: dst,
					Prepare: func(src *gofakes3.Object) (map[string]string, error) {
						prepared = append(prepared, src)
						return map[string]string{"X-Amz-Meta-Gen": "dst"}, nil
					},
				}
			}
			result, srcVersion, dstVersion, err := scb.CopyObjectSnapshot(request("new/dst"))
			if err != nil {
				t.Fatal(err)
			}
			if srcVersion != "" || dstVersion != "" {
				t.Fatalf("got the versions %q and %q", srcVersion, dstVersion)
			}
			if len(prepared) != 1 || prepared[0].Size != int64(len(body)) || !reflect.DeepEqual(prepared[0].Hash, src.Hash) || !reflect.DeepEqual(prepared[0].Metadata, srcMeta) {
				t.Fatalf("Prepare was called %d times, with %+v", len(prepared), prepared)
			}
			got, dst := b.get(t, "new/dst")
			if got != body || !reflect.DeepEqual(dst.Metadata, map[string]string{"X-Amz-Meta-Gen": "dst"}) || !reflect.DeepEqual(dst.Hash, src.Hash) {
				t.Fatalf("copied %d bytes with the metadata %v", len(got), dst.Metadata)
			}
			if result.ETag != gofakes3.FormatETag(src.Hash) {
				t.Fatalf("got the ETag %s", result.ETag)
			}

			// Onto itself, with a checksum.
			req := request("dir/src")
			req.ChecksumHeader = "X-Amz-Checksum-Sha256"
			if _, _, _, err := scb.CopyObjectSnapshot(req); err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256([]byte(body))
			want := map[string]string{"X-Amz-Meta-Gen": "dst", "X-Amz-Checksum-Sha256": base64.StdEncoding.EncodeToString(sum[:])}
			if got, obj := b.get(t, "dir/src"); got != body || !reflect.DeepEqual(obj.Metadata, want) {
				t.Fatalf("copied %d bytes onto the object itself, with the metadata %v", len(got), obj.Metadata)
			}

			// A copy that Prepare ends stores nothing.
			refused := errors.New("refused")
			req = request("refused")
			req.Prepare = func(*gofakes3.Object) (map[string]string, error) { return nil, refused }
			if _, _, _, err := scb.CopyObjectSnapshot(req); !errors.Is(err, refused) {
				t.Fatalf("got %v, want the error of Prepare", err)
			}
			if _, err := b.HeadObject("test", "refused"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
				t.Fatalf("the copy that was refused created the destination: %v", err)
			}

			// The conditions on the destination.
			ifNoneMatch, err := gofakes3.ParseWriteConditions(http.Header{"If-None-Match": {"*"}})
			if err != nil {
				t.Fatal(err)
			}
			b.put(t, "existing", "existing", nil)
			req = request("existing")
			req.Dest = ifNoneMatch
			if _, _, _, err := scb.CopyObjectSnapshot(req); !gofakes3.HasErrorCode(err, gofakes3.ErrPreconditionFailed) {
				t.Fatalf("copy onto a destination that exists: expected PreconditionFailed, got %v", err)
			}
			if got, _ := b.get(t, "existing"); got != "existing" {
				t.Fatalf("the destination is now %q", got)
			}
			req = request("created")
			req.Dest = ifNoneMatch
			if _, _, _, err := scb.CopyObjectSnapshot(req); err != nil {
				t.Fatal(err)
			}
			if got, _ := b.get(t, "created"); got != body {
				t.Fatalf("copied %d bytes", len(got))
			}

			// What is not there.
			for name, tc := range map[string]struct {
				req  gofakes3.CopyRequest
				code gofakes3.ErrorCode
			}{
				"a missing source":             {gofakes3.CopyRequest{SrcBucket: "test", SrcKey: "missing", DstBucket: "test", DstKey: "x"}, gofakes3.ErrNoSuchKey},
				"a directory":                  {gofakes3.CopyRequest{SrcBucket: "test", SrcKey: "dir", DstBucket: "test", DstKey: "x"}, gofakes3.ErrNoSuchKey},
				"a missing source bucket":      {gofakes3.CopyRequest{SrcBucket: "missing", SrcKey: "dir/src", DstBucket: "test", DstKey: "x"}, gofakes3.ErrNoSuchBucket},
				"a missing destination bucket": {gofakes3.CopyRequest{SrcBucket: "test", SrcKey: "dir/src", DstBucket: "missing", DstKey: "x"}, gofakes3.ErrNoSuchBucket},
			} {
				tc.req.Prepare = func(*gofakes3.Object) (map[string]string, error) { return map[string]string{}, nil }
				if _, _, _, err := scb.CopyObjectSnapshot(tc.req); !gofakes3.HasErrorCode(err, tc.code) {
					t.Errorf("copy of %s: expected %s, got %v", name, tc.code, err)
				}
			}
			if _, err := b.HeadObject("test", "x"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
				t.Fatalf("a copy that failed created the destination: %v", err)
			}

			b.assertNoTempFiles(t)
		})
	}
}
