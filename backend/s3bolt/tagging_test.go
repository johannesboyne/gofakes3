package s3bolt

import (
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
)

func taggingTestBackend(t *testing.T) (*Backend, gofakes3.TimeSourceAdvancer) {
	t.Helper()
	clock := gofakes3.FixedTimeSource(time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC))
	db, err := NewFile(filepath.Join(t.TempDir(), "bolt.db"), WithTimeSource(clock))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.bolt.Close() })
	if err := db.CreateBucket("b"); err != nil {
		t.Fatal(err)
	}
	return db, clock
}

func putObject(t *testing.T, db *Backend, key, body string, meta map[string]string) {
	t.Helper()
	if _, err := db.PutObject("b", key, meta, strings.NewReader(body), int64(len(body)), nil); err != nil {
		t.Fatal(err)
	}
}

func assertTagging(t *testing.T, db *Backend, key string, versionID gofakes3.VersionID, want string) {
	t.Helper()
	tags, version, err := db.GetObjectTagging("b", key, versionID)
	if err != nil {
		t.Fatalf("GetObjectTagging(%q, %q): %v", key, versionID, err)
	}
	if tags != want || version != "" {
		t.Fatalf("GetObjectTagging(%q, %q) = %q, %q; want %q and no version", key, versionID, tags, version, want)
	}
}

// SetObjectTagging changes the tags of an object and nothing else.
func TestSetObjectTaggingInPlace(t *testing.T) {
	db, clock := taggingTestBackend(t)
	putObject(t, db, "k", "hello", map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": "old=1"})
	putObject(t, db, "other", "other", map[string]string{"X-Amz-Tagging": "other=1"})

	before, err := db.GetObject("b", "k", nil)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := db.ListBucket("b", nil, gofakes3.ListBucketPage{})
	if err != nil {
		t.Fatal(err)
	}
	assertTagging(t, db, "k", "", "old=1")

	// Writing the object again would give it the time of the write.
	clock.Advance(time.Hour)
	for _, versionID := range []gofakes3.VersionID{"", "null"} {
		tags := "new=" + string(versionID)
		version, err := db.SetObjectTagging("b", "k", versionID, tags)
		if err != nil {
			t.Fatal(err)
		}
		if version != "" {
			t.Fatalf("SetObjectTagging returned version %q", version)
		}
		assertTagging(t, db, "k", "", tags)
		assertTagging(t, db, "k", "null", tags)

		after, err := db.GetObject("b", "k", nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(after.Contents)
		if err != nil || string(body) != "hello" {
			t.Fatalf("got contents %q, %v", body, err)
		}
		if !reflect.DeepEqual(after.Metadata, map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": tags}) {
			t.Fatalf("got metadata %v", after.Metadata)
		}
		if !reflect.DeepEqual(after.Hash, before.Hash) || after.Size != before.Size || after.Name != before.Name {
			t.Fatalf("SetObjectTagging changed the object:\nbefore: %+v\nafter:  %+v", before, after)
		}

		listedAfter, err := db.ListBucket("b", nil, gofakes3.ListBucketPage{})
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(listedAfter.Contents, listed.Contents) {
			t.Fatalf("SetObjectTagging changed the listing:\nbefore: %+v\nafter:  %+v", listed.Contents, listedAfter.Contents)
		}
	}

	// Another object keeps its tags.
	assertTagging(t, db, "other", "", "other=1")

	if _, err := db.SetObjectTagging("b", "k", "", ""); err != nil {
		t.Fatal(err)
	}
	assertTagging(t, db, "k", "", "")
	if obj, err := db.HeadObject("b", "k"); err != nil || obj.Metadata["X-Amz-Meta-One"] != "1" {
		t.Fatalf("got metadata %v and %v", obj.Metadata, err)
	}
}

// The tags are found and replaced whatever the case of their metadata key.
func TestSetObjectTaggingKeyCase(t *testing.T) {
	db, _ := taggingTestBackend(t)
	putObject(t, db, "k", "hello", map[string]string{"x-amz-tagging": "old=1", "X-Amz-Meta-One": "1"})
	putObject(t, db, "nil", "hello", nil)

	assertTagging(t, db, "k", "", "old=1")
	assertTagging(t, db, "nil", "", "")

	for _, key := range []string{"k", "nil"} {
		if _, err := db.SetObjectTagging("b", key, "", "new=1"); err != nil {
			t.Fatal(err)
		}
		assertTagging(t, db, key, "", "new=1")
	}

	obj, err := db.HeadObject("b", "k")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(obj.Metadata, map[string]string{"X-Amz-Tagging": "new=1", "X-Amz-Meta-One": "1"}) {
		t.Fatalf("got metadata %v", obj.Metadata)
	}
}

func TestObjectTaggingErrors(t *testing.T) {
	db, _ := taggingTestBackend(t)
	putObject(t, db, "k", "hello", map[string]string{"X-Amz-Tagging": "old=1"})

	for _, tc := range []struct {
		name        string
		bucket, key string
		versionID   gofakes3.VersionID
		code        gofakes3.ErrorCode
	}{
		{"a missing bucket", "missing", "k", "", gofakes3.ErrNoSuchBucket},
		{"a missing key", "b", "missing", "", gofakes3.ErrNoSuchKey},
		{"the null version of a missing key", "b", "missing", "null", gofakes3.ErrNoSuchKey},
		// The backend has no versions.
		{"a version", "b", "k", "3/VERSION", gofakes3.ErrNotImplemented},
	} {
		if _, _, err := db.GetObjectTagging(tc.bucket, tc.key, tc.versionID); !gofakes3.HasErrorCode(err, tc.code) {
			t.Errorf("GetObjectTagging of %s: expected %s, got %v", tc.name, tc.code, err)
		}
		if _, err := db.SetObjectTagging(tc.bucket, tc.key, tc.versionID, "k=v"); !gofakes3.HasErrorCode(err, tc.code) {
			t.Errorf("SetObjectTagging of %s: expected %s, got %v", tc.name, tc.code, err)
		}
	}

	if _, err := db.HeadObject("b", "missing"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("a tagging request created the object: %v", err)
	}
	assertTagging(t, db, "k", "", "old=1")
}
