package s3mem

import (
	"io"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
)

func taggingTestBackend(t *testing.T) (*Backend, gofakes3.TimeSourceAdvancer) {
	t.Helper()
	clock := gofakes3.FixedTimeSource(time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC))
	db := New(WithTimeSource(clock), WithVersionSeed(0))
	if err := db.CreateBucket("b"); err != nil {
		t.Fatal(err)
	}
	return db, clock
}

// putVersion writes an object and returns the ID its version has internally,
// which PutObject reports only for a bucket with versioning.
func putVersion(t *testing.T, db *Backend, key, body string, meta map[string]string) gofakes3.VersionID {
	t.Helper()
	if _, err := db.PutObject("b", key, meta, strings.NewReader(body), int64(len(body)), nil); err != nil {
		t.Fatal(err)
	}
	obj, err := db.HeadObject("b", key)
	if err != nil {
		t.Fatal(err)
	}
	return obj.VersionID
}

func setVersioning(t *testing.T, db *Backend, status gofakes3.VersioningStatus) {
	t.Helper()
	if err := db.SetVersioningConfiguration("b", gofakes3.VersioningConfiguration{Status: status}); err != nil {
		t.Fatal(err)
	}
}

func assertTagging(t *testing.T, db *Backend, key string, versionID gofakes3.VersionID, wantTags string, wantVersion gofakes3.VersionID) {
	t.Helper()
	tags, version, err := db.GetObjectTagging("b", key, versionID)
	if err != nil {
		t.Fatalf("GetObjectTagging(%q, %q): %v", key, versionID, err)
	}
	if tags != wantTags || version != wantVersion {
		t.Fatalf("GetObjectTagging(%q, %q) = %q, %q; want %q, %q", key, versionID, tags, version, wantTags, wantVersion)
	}
}

// SetObjectTagging changes the tags of an object and nothing else.
func TestSetObjectTaggingInPlace(t *testing.T) {
	db, clock := taggingTestBackend(t)
	putVersion(t, db, "k", "hello", map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": "old=1"})

	before, err := db.GetObject("b", "k", nil)
	if err != nil {
		t.Fatal(err)
	}
	head, err := db.HeadObject("b", "k")
	if err != nil {
		t.Fatal(err)
	}
	listed, err := db.ListBucket("b", nil, gofakes3.ListBucketPage{})
	if err != nil {
		t.Fatal(err)
	}
	assertTagging(t, db, "k", "", "old=1", "")

	clock.Advance(time.Hour)
	version, err := db.SetObjectTagging("b", "k", "", "new=1")
	if err != nil {
		t.Fatal(err)
	}
	if version != "" {
		t.Fatalf("in a bucket without versioning, SetObjectTagging returned version %q", version)
	}
	assertTagging(t, db, "k", "", "new=1", "")

	// An object read before still has the metadata it was read with.
	if !reflect.DeepEqual(before.Metadata, map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": "old=1"}) {
		t.Fatalf("SetObjectTagging changed the metadata of an object that was read before: %v", before.Metadata)
	}
	if body, err := io.ReadAll(before.Contents); err != nil || string(body) != "hello" {
		t.Fatalf("an object that was read before now has the contents %q, %v", body, err)
	}

	after, err := db.GetObject("b", "k", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(after.Contents)
	if err != nil || string(body) != "hello" {
		t.Fatalf("got contents %q, %v", body, err)
	}
	if !reflect.DeepEqual(after.Metadata, map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": "new=1"}) {
		t.Fatalf("got metadata %v", after.Metadata)
	}
	if !reflect.DeepEqual(after.Hash, before.Hash) || after.Size != before.Size || after.VersionID != before.VersionID {
		t.Fatalf("SetObjectTagging changed the object:\nbefore: %+v\nafter:  %+v", before, after)
	}
	if headAfter, err := db.HeadObject("b", "k"); err != nil || headAfter.VersionID != head.VersionID {
		t.Fatalf("HeadObject: got version %q and %v, want %q", headAfter.VersionID, err, head.VersionID)
	}

	listedAfter, err := db.ListBucket("b", nil, gofakes3.ListBucketPage{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(listedAfter.Contents, listed.Contents) {
		t.Fatalf("SetObjectTagging changed the listing:\nbefore: %+v\nafter:  %+v", listed.Contents[0], listedAfter.Contents[0])
	}

	versions, err := db.ListBucketVersions("b", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(versions.Versions) != 1 {
		t.Fatalf("got %d versions, want 1", len(versions.Versions))
	}

	// Removing the tags leaves an empty value, and the rest as it is.
	if _, err := db.SetObjectTagging("b", "k", "", ""); err != nil {
		t.Fatal(err)
	}
	assertTagging(t, db, "k", "", "", "")
	if obj, err := db.HeadObject("b", "k"); err != nil || obj.Metadata["X-Amz-Meta-One"] != "1" {
		t.Fatalf("got metadata %v and %v", obj.Metadata, err)
	}
}

// The tags are found and replaced whatever the case of their metadata key.
func TestSetObjectTaggingKeyCase(t *testing.T) {
	db, _ := taggingTestBackend(t)
	putVersion(t, db, "k", "hello", map[string]string{"x-amz-tagging": "old=1", "X-Amz-Meta-One": "1"})
	putVersion(t, db, "nil", "hello", nil)

	assertTagging(t, db, "k", "", "old=1", "")
	assertTagging(t, db, "nil", "", "", "")

	for _, key := range []string{"k", "nil"} {
		if _, err := db.SetObjectTagging("b", key, "", "new=1"); err != nil {
			t.Fatal(err)
		}
		assertTagging(t, db, key, "", "new=1", "")
	}

	obj, err := db.HeadObject("b", "k")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(obj.Metadata, map[string]string{"X-Amz-Tagging": "new=1", "X-Amz-Meta-One": "1"}) {
		t.Fatalf("got metadata %v", obj.Metadata)
	}
}

func TestObjectTaggingMissing(t *testing.T) {
	db, _ := taggingTestBackend(t)
	putVersion(t, db, "k", "hello", nil)

	for _, tc := range []struct {
		name        string
		bucket, key string
		versionID   gofakes3.VersionID
		code        gofakes3.ErrorCode
	}{
		{"bucket", "missing", "k", "", gofakes3.ErrNoSuchBucket},
		{"bucket with a version", "missing", "k", "null", gofakes3.ErrNoSuchBucket},
		{"key", "b", "missing", "", gofakes3.ErrNoSuchKey},
		{"key with the null version", "b", "missing", "null", gofakes3.ErrNoSuchKey},
		{"key with a version", "b", "missing", "3/VERSION", gofakes3.ErrNoSuchKey},
		{"version", "b", "k", "3/VERSION", gofakes3.ErrNoSuchVersion},
	} {
		if _, _, err := db.GetObjectTagging(tc.bucket, tc.key, tc.versionID); !gofakes3.HasErrorCode(err, tc.code) {
			t.Errorf("GetObjectTagging of a missing %s: expected %s, got %v", tc.name, tc.code, err)
		}
		if _, err := db.SetObjectTagging(tc.bucket, tc.key, tc.versionID, "k=v"); !gofakes3.HasErrorCode(err, tc.code) {
			t.Errorf("SetObjectTagging of a missing %s: expected %s, got %v", tc.name, tc.code, err)
		}
	}

	if _, err := db.HeadObject("b", "missing"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("a tagging request created the object: %v", err)
	}
	assertTagging(t, db, "k", "", "", "")
}

// A version is addressed by its ID, the null version by "null", and the
// current version by no ID at all. Tags go to that version only.
func TestObjectTaggingVersions(t *testing.T) {
	db, clock := taggingTestBackend(t)

	// Written without versioning: the null version. It has an ID inside the
	// backend, which no request finds it by.
	if reported := putVersion(t, db, "k", "null version", nil); reported != "" {
		t.Fatalf("the null version is reported with the version ID %q", reported)
	}
	internal := db.buckets["b"].object("k").data.versionID
	if internal == "" {
		t.Fatal("the null version has no internal ID")
	}
	assertTagging(t, db, "k", "", "", "")
	assertTagging(t, db, "k", "null", "", "")
	if _, _, err := db.GetObjectTagging("b", "k", internal); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchVersion) {
		t.Fatalf("the null version was found by its internal ID: %v", err)
	}

	setVersioning(t, db, gofakes3.VersioningEnabled)
	// The bucket has versioning now, so the null version is reported as such.
	assertTagging(t, db, "k", "", "", "null")

	v2 := putVersion(t, db, "k", "v2", nil)
	v3 := putVersion(t, db, "k", "v3", nil)
	clock.Advance(time.Hour)

	list := func() []gofakes3.VersionItem {
		t.Helper()
		out, err := db.ListBucketVersions("b", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return out.Versions
	}
	versions := list()
	if len(versions) != 3 {
		t.Fatalf("got %d versions, want 3", len(versions))
	}

	for _, tc := range []struct {
		versionID gofakes3.VersionID
		tags      string
		resolved  gofakes3.VersionID
	}{
		{"null", "which=null", "null"},
		{v2, "which=v2", v2},
		{v3, "which=v3", v3},
		{"", "which=current", v3},
	} {
		resolved, err := db.SetObjectTagging("b", "k", tc.versionID, tc.tags)
		if err != nil {
			t.Fatalf("SetObjectTagging of version %q: %v", tc.versionID, err)
		}
		if resolved != tc.resolved {
			t.Fatalf("SetObjectTagging of version %q returned version %q, want %q", tc.versionID, resolved, tc.resolved)
		}
		assertTagging(t, db, "k", tc.versionID, tc.tags, tc.resolved)
	}
	assertTagging(t, db, "k", "null", "which=null", "null")
	assertTagging(t, db, "k", v2, "which=v2", v2)
	assertTagging(t, db, "k", v3, "which=current", v3)

	if got := list(); !reflect.DeepEqual(got, versions) {
		t.Fatalf("tagging changed the versions:\nbefore: %+v\nafter:  %+v", versions, got)
	}
	for versionID, want := range map[gofakes3.VersionID]string{"null": "null version", v2: "v2", v3: "v3", "": "v3"} {
		obj, err := db.GetObjectVersion("b", "k", versionID, nil)
		if err != nil {
			t.Fatal(err)
		}
		if body, _ := io.ReadAll(obj.Contents); string(body) != want {
			t.Fatalf("version %q is now %q, want %q", versionID, body, want)
		}
	}

	// A delete marker has no tags, and hides the object from a request
	// without a version.
	deleted, err := db.DeleteObject("b", "k")
	if err != nil || !deleted.IsDeleteMarker {
		t.Fatalf("DeleteObject: %+v, %v", deleted, err)
	}
	if _, _, err := db.GetObjectTagging("b", "k", deleted.VersionID); !gofakes3.HasErrorCode(err, gofakes3.ErrMethodNotAllowed) {
		t.Fatalf("GetObjectTagging of a delete marker: expected MethodNotAllowed, got %v", err)
	}
	if _, err := db.SetObjectTagging("b", "k", deleted.VersionID, "k=v"); !gofakes3.HasErrorCode(err, gofakes3.ErrMethodNotAllowed) {
		t.Fatalf("SetObjectTagging of a delete marker: expected MethodNotAllowed, got %v", err)
	}
	if _, _, err := db.GetObjectTagging("b", "k", ""); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("GetObjectTagging of a deleted object: expected NoSuchKey, got %v", err)
	}
	if _, err := db.SetObjectTagging("b", "k", "", "k=v"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("SetObjectTagging of a deleted object: expected NoSuchKey, got %v", err)
	}
	assertTagging(t, db, "k", v2, "which=v2", v2)
	assertTagging(t, db, "k", "null", "which=null", "null")
}

// An object written to a bucket with versioning has no null version.
func TestObjectTaggingNoNullVersion(t *testing.T) {
	db, _ := taggingTestBackend(t)
	setVersioning(t, db, gofakes3.VersioningEnabled)
	v1 := putVersion(t, db, "k", "v1", nil)
	putVersion(t, db, "k", "v2", nil)

	if _, _, err := db.GetObjectTagging("b", "k", "null"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchVersion) {
		t.Fatalf("GetObjectTagging of the null version: expected NoSuchVersion, got %v", err)
	}
	if _, err := db.SetObjectTagging("b", "k", "null", "k=v"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchVersion) {
		t.Fatalf("SetObjectTagging of the null version: expected NoSuchVersion, got %v", err)
	}
	assertTagging(t, db, "k", "", "", gofakes3.VersionID(mustCurrentVersion(t, db, "k")))
	assertTagging(t, db, "k", v1, "", v1)

	// With versioning suspended, a PUT writes the null version.
	setVersioning(t, db, gofakes3.VersioningSuspended)
	putVersion(t, db, "k", "v3", nil)
	resolved, err := db.SetObjectTagging("b", "k", "", "which=null")
	if err != nil || resolved != "null" {
		t.Fatalf("SetObjectTagging of a current null version returned %q and %v", resolved, err)
	}
	assertTagging(t, db, "k", "null", "which=null", "null")
}

func mustCurrentVersion(t *testing.T, db *Backend, key string) gofakes3.VersionID {
	t.Helper()
	obj, err := db.GetObject("b", key, nil)
	if err != nil {
		t.Fatal(err)
	}
	return obj.VersionID
}

// Readers use the metadata of an object without the lock of the backend.
// Run with -race.
func TestSetObjectTaggingWhileReading(t *testing.T) {
	db, _ := taggingTestBackend(t)
	putVersion(t, db, "k", "hello", map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": "n=0"})

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				obj, err := db.HeadObject("b", "k")
				if err != nil {
					t.Error(err)
					return
				}
				n := 0
				for k, v := range obj.Metadata {
					n += len(k) + len(v)
				}
				if n == 0 || obj.Metadata["X-Amz-Meta-One"] != "1" {
					t.Errorf("got metadata %v", obj.Metadata)
					return
				}
			}
		}()
	}

	for i := 0; i < 2000; i++ {
		tags := "n=" + strings.Repeat("1", i%7+1)
		if _, err := db.SetObjectTagging("b", "k", "", tags); err != nil {
			t.Fatal(err)
		}
		if got, _, err := db.GetObjectTagging("b", "k", ""); err != nil || got != tags {
			t.Fatalf("got %q and %v, want %q", got, err, tags)
		}
	}
	close(stop)
	wg.Wait()
}
