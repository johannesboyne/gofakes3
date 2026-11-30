package s3mem

import (
	"io"
	"reflect"
	"sort"
	"testing"

	"github.com/johannesboyne/gofakes3"
)

// versionsOf describes the versions of an object as they are stored: the
// contents of each, with "(null)" for the null version, "(marker)" for a
// delete marker and "*" for the current version.
func versionsOf(t *testing.T, db *Backend, key string) []string {
	t.Helper()
	obj := db.buckets["b"].object(key)
	if obj == nil {
		return nil
	}

	describe := func(ver *bucketData, current bool) string {
		s := string(ver.body)
		if ver.deleteMarker {
			s += "(marker)"
		}
		if ver.nullVersion {
			s += "(null)"
		}
		if current {
			s += "*"
		}
		return s
	}

	var out []string
	if obj.data == nil {
		t.Fatalf("%s is stored without a current version", key)
	}
	out = append(out, describe(obj.data, true))
	if obj.versions != nil {
		iter := obj.versions.Iterator()
		for iter.Next() {
			out = append(out, describe(iter.Value().(*bucketData), false))
		}
		iter.Close()
	}
	sort.Strings(out)
	return out
}

func assertVersions(t *testing.T, db *Backend, key string, want ...string) {
	t.Helper()
	sort.Strings(want)
	if got := versionsOf(t, db, key); len(got)+len(want) > 0 && !reflect.DeepEqual(got, want) {
		t.Fatalf("versions of %s: got %v, want %v", key, got, want)
	}
}

func assertVersion(t *testing.T, db *Backend, key string, versionID gofakes3.VersionID, wantBody string, wantVersion gofakes3.VersionID) {
	t.Helper()
	obj, err := db.GetObjectVersion("b", key, versionID, nil)
	if err != nil {
		t.Fatalf("GetObjectVersion(%q, %q): %v", key, versionID, err)
	}
	body, _ := io.ReadAll(obj.Contents)
	head, err := db.HeadObjectVersion("b", key, versionID)
	if err != nil {
		t.Fatalf("HeadObjectVersion(%q, %q): %v", key, versionID, err)
	}
	if string(body) != wantBody || obj.VersionID != wantVersion || head.VersionID != wantVersion || head.Size != int64(len(wantBody)) {
		t.Fatalf("version %q of %s: got %q with version %q, and HEAD with version %q; want %q with version %q",
			versionID, key, body, obj.VersionID, head.VersionID, wantBody, wantVersion)
	}
}

// An object has one null version at most. A write without versioning, or
// with versioning suspended, replaces it and keeps the versions with an ID.
func TestNullVersionIsReplaced(t *testing.T) {
	db, _ := taggingTestBackend(t)

	putVersion(t, db, "k", "first", nil)
	putVersion(t, db, "k", "second", nil)
	assertVersions(t, db, "k", "second(null)*")
	assertVersion(t, db, "k", "", "second", "")
	assertVersion(t, db, "k", "null", "second", "")

	setVersioning(t, db, gofakes3.VersioningEnabled)
	v3 := putVersion(t, db, "k", "third", nil)
	assertVersions(t, db, "k", "second(null)", "third*")
	assertVersion(t, db, "k", "", "third", v3)
	assertVersion(t, db, "k", "null", "second", "null")

	// Suspended: the PUT is the null version. The one there was is gone, and
	// the version with an ID stays.
	setVersioning(t, db, gofakes3.VersioningSuspended)
	if reported := putVersion(t, db, "k", "fourth", nil); reported != "null" {
		t.Fatalf("a PUT with versioning suspended is reported with the version ID %q", reported)
	}
	assertVersions(t, db, "k", "third", "fourth(null)*")
	assertVersion(t, db, "k", "", "fourth", "null")
	assertVersion(t, db, "k", "null", "fourth", "null")
	assertVersion(t, db, "k", v3, "third", v3)

	putVersion(t, db, "k", "fifth", nil)
	assertVersions(t, db, "k", "third", "fifth(null)*")

	// A DELETE with versioning suspended puts a delete marker in the place of
	// the null version.
	deleted, err := db.DeleteObject("b", "k")
	if err != nil || !deleted.IsDeleteMarker || deleted.VersionID != "null" {
		t.Fatalf("DeleteObject: %+v, %v", deleted, err)
	}
	assertVersions(t, db, "k", "third", "(marker)(null)*")
	if _, err := db.HeadObject("b", "k"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("HeadObject of a deleted object: %v", err)
	}
	assertVersion(t, db, "k", v3, "third", v3)

	// Without the marker, the version before it is the current one.
	deleted, err = db.DeleteObjectVersion("b", "k", "null")
	if err != nil || !deleted.IsDeleteMarker || deleted.VersionID != "null" {
		t.Fatalf("DeleteObjectVersion of the null version: %+v, %v", deleted, err)
	}
	assertVersions(t, db, "k", "third*")
	assertVersion(t, db, "k", "", "third", v3)

	// With versioning enabled, a PUT has an ID and keeps the null version.
	putVersion(t, db, "k", "sixth", nil)
	assertVersions(t, db, "k", "third", "sixth(null)*")
	setVersioning(t, db, gofakes3.VersioningEnabled)
	v7 := putVersion(t, db, "k", "seventh", nil)
	assertVersions(t, db, "k", "third", "sixth(null)", "seventh*")
	assertVersion(t, db, "k", "null", "sixth", "null")
	assertVersion(t, db, "k", v7, "seventh", v7)
}

// The ID that a null version has inside the backend is not a version ID:
// nothing is found or deleted by it, and nothing reports it.
func TestNullVersionInternalID(t *testing.T) {
	db, _ := taggingTestBackend(t)
	putVersion(t, db, "k", "first", nil)
	internal := db.buckets["b"].object("k").data.versionID

	for _, status := range []gofakes3.VersioningStatus{gofakes3.VersioningNone, gofakes3.VersioningEnabled, gofakes3.VersioningSuspended} {
		if status != gofakes3.VersioningNone {
			setVersioning(t, db, status)
		}
		reported := gofakes3.VersionID("null")
		if status == gofakes3.VersioningNone {
			reported = ""
		}

		if _, err := db.GetObjectVersion("b", "k", internal, nil); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchVersion) {
			t.Fatalf("%q: GetObjectVersion by the internal ID: %v", status, err)
		}
		if _, err := db.HeadObjectVersion("b", "k", internal); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchVersion) {
			t.Fatalf("%q: HeadObjectVersion by the internal ID: %v", status, err)
		}
		if result, err := db.DeleteObjectVersion("b", "k", internal); err != nil || result != (gofakes3.ObjectDeleteResult{}) {
			t.Fatalf("%q: DeleteObjectVersion by the internal ID: %+v, %v", status, result, err)
		}
		assertVersions(t, db, "k", "first(null)*")

		for _, get := range []func() (*gofakes3.Object, error){
			func() (*gofakes3.Object, error) { return db.HeadObject("b", "k") },
			func() (*gofakes3.Object, error) { return db.GetObject("b", "k", nil) },
		} {
			obj, err := get()
			if err != nil || obj.VersionID != reported {
				t.Fatalf("%q: the object is reported with the version ID %q, %v; want %q", status, obj.VersionID, err, reported)
			}
		}
		assertVersion(t, db, "k", "null", "first", reported)

		list, err := db.ListBucketVersions("b", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		// An empty version ID in a listing stands for the null version.
		if len(list.Versions) != 1 || list.Versions[0].GetVersionID() != "" {
			t.Fatalf("%q: the versions are listed as %+v", status, list.Versions)
		}
	}

	if result, err := db.DeleteObjectVersion("b", "k", "null"); err != nil || result.VersionID != "null" || result.IsDeleteMarker {
		t.Fatalf("DeleteObjectVersion of the null version: %+v, %v", result, err)
	}
	assertVersions(t, db, "k")
	if _, err := db.HeadObject("b", "k"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("HeadObject of an object without versions: %v", err)
	}
}

// Deleting the current version of an object leaves the most recent of its
// other versions as the current one, and an object that can be read.
func TestDeleteCurrentVersion(t *testing.T) {
	db, _ := taggingTestBackend(t)
	setVersioning(t, db, gofakes3.VersioningEnabled)
	v1 := putVersion(t, db, "k", "one", nil)
	v2 := putVersion(t, db, "k", "two", nil)
	v3 := putVersion(t, db, "k", "three", nil)

	if _, err := db.DeleteObjectVersion("b", "k", v3); err != nil {
		t.Fatal(err)
	}
	assertVersions(t, db, "k", "one", "two*")
	assertVersion(t, db, "k", "", "two", v2)
	list, err := db.ListBucket("b", nil, gofakes3.ListBucketPage{})
	if err != nil || len(list.Contents) != 1 || list.Contents[0].Size != 3 {
		t.Fatalf("the bucket lists %+v, %v", list.Contents, err)
	}

	// A delete marker, and then the marker deleted.
	marker, err := db.DeleteObject("b", "k")
	if err != nil || !marker.IsDeleteMarker {
		t.Fatalf("DeleteObject: %+v, %v", marker, err)
	}
	assertVersions(t, db, "k", "one", "two", "(marker)*")
	if result, err := db.DeleteObjectVersion("b", "k", marker.VersionID); err != nil || !result.IsDeleteMarker {
		t.Fatalf("DeleteObjectVersion of the marker: %+v, %v", result, err)
	}
	assertVersions(t, db, "k", "one", "two*")
	assertVersion(t, db, "k", "", "two", v2)

	// An older version, a version that does not exist, and the rest.
	for _, versionID := range []gofakes3.VersionID{v1, v1, "3/NOSUCHVERSION", "null"} {
		if _, err := db.DeleteObjectVersion("b", "k", versionID); err != nil {
			t.Fatal(err)
		}
		assertVersions(t, db, "k", "two*")
	}
	if _, err := db.DeleteObjectVersion("b", "k", v2); err != nil {
		t.Fatal(err)
	}
	assertVersions(t, db, "k")
	if _, err := db.GetObject("b", "k", nil); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
		t.Fatalf("GetObject of an object without versions: %v", err)
	}
	if list, err := db.ListBucket("b", nil, gofakes3.ListBucketPage{}); err != nil || len(list.Contents) != 0 {
		t.Fatalf("the bucket lists %+v, %v", list.Contents, err)
	}
}
