package gofakes3_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
)

// versionedObject makes the requests of the tests below for one object in the
// default bucket.
type versionedObject struct {
	t   *testing.T
	ts  *testServer
	key string
}

func (o versionedObject) put(body string) string {
	o.t.Helper()
	out, err := o.ts.s3Client().PutObject(context.TODO(), &s3.PutObjectInput{
		Bucket: aws.String(defaultBucket), Key: aws.String(o.key), Body: strings.NewReader(body),
	})
	if err != nil {
		o.t.Fatal(err)
	}
	return aws.ToString(out.VersionId)
}

// get returns the contents of a version and the version ID of the response.
func (o versionedObject) get(version string) (body, reported string, err error) {
	in := &s3.GetObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String(o.key)}
	if version != "" {
		in.VersionId = aws.String(version)
	}
	out, err := o.ts.s3Client().GetObject(context.TODO(), in)
	if err != nil {
		return "", "", err
	}
	defer out.Body.Close()
	got, err := io.ReadAll(out.Body)
	return string(got), aws.ToString(out.VersionId), err
}

// assertGet checks the contents and the reported version ID of a version, for
// GET and for HEAD.
func (o versionedObject) assertGet(version, wantBody, wantVersion string) {
	o.t.Helper()
	body, reported, err := o.get(version)
	if err != nil || body != wantBody || reported != wantVersion {
		o.t.Fatalf("GET of version %q answered with %q, version %q and %v; want %q and version %q", version, body, reported, err, wantBody, wantVersion)
	}

	in := &s3.HeadObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String(o.key)}
	if version != "" {
		in.VersionId = aws.String(version)
	}
	head, err := o.ts.s3Client().HeadObject(context.TODO(), in)
	if err != nil {
		o.t.Fatalf("HEAD of version %q: %v", version, err)
	}
	wantETag := `"` + hashMD5Bytes([]byte(wantBody)).Hex() + `"`
	if aws.ToString(head.ETag) != wantETag || aws.ToInt64(head.ContentLength) != int64(len(wantBody)) || aws.ToString(head.VersionId) != wantVersion {
		o.t.Fatalf("HEAD of version %q answered with ETag %s, %d bytes and version %q; want %s, %d bytes and version %q",
			version, aws.ToString(head.ETag), aws.ToInt64(head.ContentLength), aws.ToString(head.VersionId), wantETag, len(wantBody), wantVersion)
	}
}

func (o versionedObject) delete(version string) *s3.DeleteObjectOutput {
	o.t.Helper()
	in := &s3.DeleteObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String(o.key)}
	if version != "" {
		in.VersionId = aws.String(version)
	}
	out, err := o.ts.s3Client().DeleteObject(context.TODO(), in)
	if err != nil {
		o.t.Fatalf("DELETE of version %q: %v", version, err)
	}
	return out
}

// assertVersions checks what ListObjectVersions returns for the bucket: the
// version IDs, each with "*" appended if it is the latest and with a "marker "
// in front if it is a delete marker.
func (o versionedObject) assertVersions(want ...string) {
	o.t.Helper()
	out, err := o.ts.s3Client().ListObjectVersions(context.TODO(), &s3.ListObjectVersionsInput{Bucket: aws.String(defaultBucket)})
	if err != nil {
		o.t.Fatal(err)
	}

	latest := func(is *bool) string {
		if aws.ToBool(is) {
			return "*"
		}
		return ""
	}
	got := []string{}
	for _, v := range out.Versions {
		got = append(got, aws.ToString(v.VersionId)+latest(v.IsLatest))
	}
	for _, m := range out.DeleteMarkers {
		got = append(got, "marker "+aws.ToString(m.VersionId)+latest(m.IsLatest))
	}
	sort.Strings(got)
	sort.Strings(want)
	if len(got)+len(want) > 0 && !reflect.DeepEqual(got, want) {
		o.t.Fatalf("versions: got %v, want %v", got, want)
	}
}

func setVersioning(t *testing.T, ts *testServer, status gofakes3.VersioningStatus) {
	t.Helper()
	mem := ts.backend.(*s3mem.Backend)
	if err := mem.SetVersioningConfiguration(defaultBucket, gofakes3.VersioningConfiguration{Status: status}); err != nil {
		t.Fatal(err)
	}
}

// The null version of an object is the one written while its bucket was not
// versioned. Every request that names a version finds it as "null", and only
// as that: the ID it has inside the backend is not shown and not accepted.
func TestNullVersion(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket, key := aws.String(defaultBucket), aws.String("object")
	o := versionedObject{t, ts, "object"}

	// A bucket without versioning: the object is its null version, and no
	// version ID is reported for it.
	if version := o.put("first"); version != "" {
		t.Fatalf("PUT in a bucket without versioning answered with version %q", version)
	}
	o.assertGet("", "first", "")
	o.assertGet("null", "first", "")
	o.assertVersions("null*")

	// With versioning, the next PUT leaves the null version behind.
	setVersioning(t, ts, gofakes3.VersioningEnabled)
	v2 := o.put("second")
	if v2 == "" || v2 == "null" {
		t.Fatalf("PUT in a bucket with versioning answered with version %q", v2)
	}
	o.assertVersions(v2+"*", "null")
	o.assertGet("", "second", v2)
	o.assertGet(v2, "second", v2)
	o.assertGet("null", "first", "null")

	// The tags of the null version.
	tagged, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String("null"), Tagging: tagging("which", "null")})
	ts.OK(err)
	if aws.ToString(tagged.VersionId) != "null" {
		t.Fatalf("PutObjectTagging of the null version answered with version %q", aws.ToString(tagged.VersionId))
	}
	if tags, version, err := getTags(ts, "object", "null"); err != nil || version != "null" || !reflect.DeepEqual(tags, map[string]string{"which": "null"}) {
		t.Fatalf("GetObjectTagging of the null version answered with %v, version %q and %v", tags, version, err)
	}
	assertVersionTags(t, ts, "object", "", map[string]string{})
	assertVersionTags(t, ts, "object", v2, map[string]string{})
	o.assertVersions(v2+"*", "null")

	// Deleting the null version removes it, and nothing else: no delete
	// marker is added, as a DELETE without a version would do.
	deleted := o.delete("null")
	if aws.ToString(deleted.VersionId) != "null" || aws.ToBool(deleted.DeleteMarker) {
		t.Fatalf("DELETE of the null version answered with version %q and delete marker %v", aws.ToString(deleted.VersionId), aws.ToBool(deleted.DeleteMarker))
	}
	o.assertVersions(v2 + "*")
	o.assertGet("", "second", v2)
	_, _, err = o.get("null")
	assertErrorStatus(t, "GET of the null version that was deleted", err, gofakes3.ErrNoSuchVersion, http.StatusNotFound)
	_, _, err = getTags(ts, "object", "null")
	assertErrorStatus(t, "GetObjectTagging of the null version that was deleted", err, gofakes3.ErrNoSuchVersion, http.StatusNotFound)

	// There is nothing left to delete under that name, which is not an error.
	o.delete("null")
	o.assertVersions(v2 + "*")
}

// With versioning suspended, a PUT writes the null version. It replaces the
// null version there is and keeps the versions that have an ID.
func TestNullVersionSuspended(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	o := versionedObject{t, ts, "object"}

	o.put("first")
	setVersioning(t, ts, gofakes3.VersioningEnabled)
	v2 := o.put("second")
	setVersioning(t, ts, gofakes3.VersioningSuspended)
	o.assertVersions(v2+"*", "null")

	o.put("third")
	o.assertVersions(v2, "null*")
	o.assertGet("", "third", "null")
	o.assertGet("null", "third", "null")
	o.assertGet(v2, "second", v2)

	o.put("fourth")
	o.assertVersions(v2, "null*")
	o.assertGet("null", "fourth", "null")
	o.assertGet(v2, "second", v2)

	// A DELETE without a version puts a delete marker in the place of the
	// null version.
	deleted := o.delete("")
	if aws.ToString(deleted.VersionId) != "null" || !aws.ToBool(deleted.DeleteMarker) {
		t.Fatalf("DELETE answered with version %q and delete marker %v", aws.ToString(deleted.VersionId), aws.ToBool(deleted.DeleteMarker))
	}
	o.assertVersions(v2, "marker null*")
	_, _, err := o.get("")
	assertErrorStatus(t, "GET of a deleted object", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
	o.assertGet(v2, "second", v2)

	// Without the marker, the version before it is the current one again.
	deleted = o.delete("null")
	if aws.ToString(deleted.VersionId) != "null" || !aws.ToBool(deleted.DeleteMarker) {
		t.Fatalf("DELETE of the null version answered with version %q and delete marker %v", aws.ToString(deleted.VersionId), aws.ToBool(deleted.DeleteMarker))
	}
	o.assertVersions(v2 + "*")
	o.assertGet("", "second", v2)

	// With versioning enabled again, a version gets an ID, and the null
	// version that is written after that is still the only one.
	setVersioning(t, ts, gofakes3.VersioningEnabled)
	v5 := o.put("fifth")
	setVersioning(t, ts, gofakes3.VersioningSuspended)
	o.put("sixth")
	o.put("seventh")
	o.assertVersions(v2, v5, "null*")
	o.assertGet("", "seventh", "null")
	o.assertGet(v5, "fifth", v5)
}

// Deleting the current version of an object by its ID leaves the version
// before it as the current one.
func TestDeleteCurrentVersion(t *testing.T) {
	ts := newTestServer(t, withVersioning())
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	o := versionedObject{t, ts, "object"}

	v1, v2, v3 := o.put("one"), o.put("second"), o.put("the third")
	o.assertVersions(v1, v2, v3+"*")

	// HEAD of a version is of that version, not of the current one.
	o.assertGet(v1, "one", v1)
	o.assertGet(v2, "second", v2)
	o.assertGet("", "the third", v3)

	o.delete(v3)
	o.assertVersions(v1, v2+"*")
	o.assertGet("", "second", v2)
	list, err := svc.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(defaultBucket)})
	ts.OK(err)
	if len(list.Contents) != 1 || aws.ToInt64(list.Contents[0].Size) != int64(len("second")) {
		t.Fatalf("the bucket lists %+v", list.Contents)
	}

	// An older version: the current one stays.
	o.delete(v1)
	o.assertVersions(v2 + "*")
	o.assertGet("", "second", v2)

	o.delete(v2)
	o.assertVersions()
	_, _, err = o.get("")
	assertErrorStatus(t, "GET of an object without versions", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
	list, err = svc.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(defaultBucket)})
	ts.OK(err)
	if len(list.Contents) != 0 {
		t.Fatalf("the bucket lists %+v", list.Contents)
	}

	// A version that does not exist.
	v4 := o.put("fourth")
	for _, version := range []string{"null", v1, "3/NOSUCHVERSION"} {
		_, _, err = o.get(version)
		assertErrorStatus(t, "GET of version "+version, err, gofakes3.ErrNoSuchVersion, http.StatusNotFound)
		o.delete(version)
	}
	o.assertVersions(v4 + "*")
}

// DeleteObjects removes the null version of an object as well, which is how
// clients empty a bucket that was never versioned.
func TestDeleteObjectsNullVersion(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()

	ts.backendPutString(defaultBucket, "one", nil, "hello")
	ts.backendPutString(defaultBucket, "two", nil, "hello")

	out, err := svc.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: aws.String(defaultBucket),
		Delete: &s3types.Delete{Objects: []s3types.ObjectIdentifier{
			{Key: aws.String("one"), VersionId: aws.String("null")},
			{Key: aws.String("two"), VersionId: aws.String("null")},
		}},
	})
	ts.OK(err)
	if len(out.Deleted) != 2 || len(out.Errors) != 0 {
		t.Fatalf("deleted %d objects with %d errors", len(out.Deleted), len(out.Errors))
	}
	for _, key := range []string{"one", "two"} {
		if exists, _ := ts.backendObjectExists(defaultBucket, key); exists {
			t.Errorf("%s was not deleted", key)
		}
	}
}

// Without versions, an object is its own null version and has no other:
// '?versionId=null' names the object. That holds for a backend that has no
// versions and for one whose versions WithoutVersioning disabled.
func TestNullVersionWithoutVersions(t *testing.T) {
	test := func(t *testing.T, ts *testServer, versioned bool) {
		svc := ts.s3Client()
		ctx := context.TODO()
		o := versionedObject{t, ts, "dir/object"}

		o.put("hello")
		o.assertGet("", "hello", "")
		o.assertGet("null", "hello", "")

		// Another version cannot be asked for, or does not exist.
		code, status := gofakes3.ErrNotImplemented, http.StatusNotImplemented
		if versioned {
			code, status = gofakes3.ErrNoSuchVersion, http.StatusNotFound
		}
		_, _, err := o.get("3/NOSUCHVERSION")
		assertErrorStatus(t, "GET of a version", err, code, status)
		_, err = svc.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(defaultBucket), Key: aws.String(o.key), VersionId: aws.String("3/NOSUCHVERSION")})
		if httpStatus(err) != status {
			t.Fatalf("HEAD of a version: got %v, want status %d", err, status)
		}
		res, _ := rawRequest(t, ts, "DELETE", "/"+defaultBucket+"/"+o.key+"?versionId=3/NOSUCHVERSION", "", nil)
		if want := map[bool]int{true: http.StatusNoContent, false: http.StatusNotImplemented}[versioned]; res.StatusCode != want {
			t.Fatalf("DELETE of a version: got status %d, want %d", res.StatusCode, want)
		}
		o.assertGet("", "hello", "")

		deleted := o.delete("null")
		if aws.ToBool(deleted.DeleteMarker) {
			t.Fatal("DELETE of the null version added a delete marker")
		}
		_, _, err = o.get("")
		assertErrorStatus(t, "GET of the object that was deleted", err, gofakes3.ErrNoSuchKey, http.StatusNotFound)
		if exists, _ := ts.backendObjectExists(defaultBucket, o.key); exists {
			t.Fatal("DELETE of the null version left the object")
		}
	}

	runWithAllBackends(t, func(t *testing.T, ts *testServer) {
		test(t, ts, implements[gofakes3.VersionedBackend](ts.backend))
	})

	t.Run("WithoutVersioning", func(t *testing.T) {
		ts := newTestServer(t, withBackend(s3mem.New()), withFakerOptions(gofakes3.WithoutVersioning()))
		defer ts.Close()
		test(t, ts, false)
	})
}

// WithoutVersioning disables versions for tagging as well, whatever the
// backend could do: a request for a version is not implemented, and no
// response names a version.
func TestObjectTaggingWithoutVersioning(t *testing.T) {
	mem := s3mem.New()
	ts := newTestServer(t, withBackend(mem), withFakerOptions(gofakes3.WithoutVersioning()))
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket, key := aws.String(defaultBucket), aws.String("object")

	// The backend has versions all the same.
	ts.OK(mem.SetVersioningConfiguration(defaultBucket, gofakes3.VersioningConfiguration{Status: gofakes3.VersioningEnabled}))
	put := func(body string) string {
		result, err := mem.PutObject(defaultBucket, "object", map[string]string{"X-Amz-Tagging": "which=" + body}, strings.NewReader(body), int64(len(body)), nil)
		ts.OK(err)
		return string(result.VersionID)
	}
	v1, v2 := put("v1"), put("v2")
	if v1 == "" || v2 == "" {
		t.Fatal("the backend did not create versions")
	}
	backendTags := func(version string) string {
		t.Helper()
		tags, _, err := mem.GetObjectTagging(defaultBucket, "object", gofakes3.VersionID(version))
		ts.OK(err)
		return tags
	}

	for _, version := range []string{v1, v2, "3/NOSUCHVERSION"} {
		_, _, err := getTags(ts, "object", version)
		assertErrorStatus(t, "GetObjectTagging of a version", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
		_, err = svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String(version), Tagging: tagging("k", "v")})
		assertErrorStatus(t, "PutObjectTagging of a version", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
		_, err = svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key, VersionId: aws.String(version)})
		assertErrorStatus(t, "DeleteObjectTagging of a version", err, gofakes3.ErrNotImplemented, http.StatusNotImplemented)
	}
	if got := fmt.Sprint(backendTags(v1), " ", backendTags(v2)); got != "which=v1 which=v2" {
		t.Fatalf("a request for a version changed the tags to %s", got)
	}

	// Without a version, and with the null version, the object itself.
	for i, version := range []*string{nil, aws.String("null")} {
		value := fmt.Sprint("current", i)
		tagged, err := svc.PutObjectTagging(ctx, &s3.PutObjectTaggingInput{Bucket: bucket, Key: key, VersionId: version, Tagging: tagging("which", value)})
		ts.OK(err)
		if tagged.VersionId != nil {
			t.Fatalf("PutObjectTagging answered with version %q", aws.ToString(tagged.VersionId))
		}
		tags, reported, err := getTags(ts, "object", aws.ToString(version))
		if err != nil || reported != "" || !reflect.DeepEqual(tags, map[string]string{"which": value}) {
			t.Fatalf("GetObjectTagging answered with %v, version %q and %v", tags, reported, err)
		}
		if got := fmt.Sprint(backendTags(v1), " ", backendTags(v2)); got != "which=v1 which="+value {
			t.Fatalf("the tags of the versions are now %s", got)
		}
	}

	deleted, err := svc.DeleteObjectTagging(ctx, &s3.DeleteObjectTaggingInput{Bucket: bucket, Key: key})
	ts.OK(err)
	if deleted.VersionId != nil {
		t.Fatalf("DeleteObjectTagging answered with version %q", aws.ToString(deleted.VersionId))
	}
	if got := fmt.Sprint(backendTags(v1), " ", backendTags(v2)); got != "which=v1 " {
		t.Fatalf("the tags of the versions are now %s", got)
	}
}

// ListObjectVersions must populate next markers on truncated pages and accept
// "null" as version-id-marker when paginating past a listed null version.
func TestListObjectVersionsNullMarkerPagination(t *testing.T) {
	ts := newTestServer(t)
	defer ts.Close()
	svc := ts.s3Client()
	ctx := context.TODO()
	bucket := aws.String(defaultBucket)

	// Put before enabling versioning creates a null version, then enable
	// versioning and overwrite to create a numbered version.
	_, err := svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: aws.String("k"), Body: strings.NewReader("v0")})
	ts.OK(err)
	_, err = svc.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  bucket,
		VersioningConfiguration: &s3types.VersioningConfiguration{Status: s3types.BucketVersioningStatusEnabled},
	})
	ts.OK(err)
	v1, err := svc.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: aws.String("k"), Body: strings.NewReader("v1")})
	ts.OK(err)

	var got []string
	var keyMarker, verMarker *string
	for page := 0; page < 5; page++ {
		out, err := svc.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
			Bucket:          bucket,
			MaxKeys:         aws.Int32(1),
			KeyMarker:       keyMarker,
			VersionIdMarker: verMarker,
		})
		ts.OK(err)
		for _, v := range out.Versions {
			got = append(got, aws.ToString(v.VersionId))
		}
		if !aws.ToBool(out.IsTruncated) {
			break
		}
		if aws.ToString(out.NextKeyMarker) == "" || aws.ToString(out.NextVersionIdMarker) == "" {
			t.Fatalf("truncated page %d missing next markers: key=%q ver=%q",
				page, aws.ToString(out.NextKeyMarker), aws.ToString(out.NextVersionIdMarker))
		}
		keyMarker = out.NextKeyMarker
		verMarker = out.NextVersionIdMarker
	}

	want := []string{"null", aws.ToString(v1.VersionId)}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("paginated versions = %v, want %v", got, want)
	}
}
