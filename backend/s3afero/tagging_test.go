package s3afero

import (
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/spf13/afero"

	"github.com/johannesboyne/gofakes3"
)

// taggingBackend is a backend with the bucket "test", and what a test needs
// to look behind it.
type taggingBackend struct {
	name string
	gofakes3.Backend
	gofakes3.TaggingBackend

	// dataFs holds the contents of the objects of the bucket.
	dataFs afero.Fs
	// metaDir is where the metadata is, if it is on the OS file system.
	metaDir string
}

func taggingBackends(t *testing.T) []taggingBackend {
	t.Helper()

	osFs := func() (afero.Fs, string) {
		dir := t.TempDir()
		fs, err := FsPath(dir, 0)
		if err != nil {
			t.Fatal(err)
		}
		return fs, dir
	}

	var backends []taggingBackend
	add := func(name string, dataFs, metaFs afero.Fs, metaDir string) {
		single, err := SingleBucket("test", dataFs, metaFs)
		if err != nil {
			t.Fatal(err)
		}
		backends = append(backends, taggingBackend{name + "-single", single, single, dataFs, metaDir})
	}
	add("mem", afero.NewMemMapFs(), nil, "")
	singleData, _ := osFs()
	singleMeta, singleMetaDir := osFs()
	add("os", singleData, singleMeta, singleMetaDir)

	for _, tc := range []struct {
		name string
		fs   func() (afero.Fs, string)
	}{
		{"mem", func() (afero.Fs, string) { return afero.NewMemMapFs(), "" }},
		{"os", osFs},
	} {
		fs, dir := tc.fs()
		multi, err := MultiBucket(fs)
		if err != nil {
			t.Fatal(err)
		}
		if err := multi.CreateBucket("test"); err != nil {
			t.Fatal(err)
		}
		metaDir := ""
		if dir != "" {
			metaDir = filepath.Join(dir, "metadata")
		}
		backends = append(backends, taggingBackend{tc.name + "-multi", multi, multi, afero.NewBasePathFs(fs, filepath.Join("buckets", "test")), metaDir})
	}

	return backends
}

func (b taggingBackend) put(t *testing.T, key, body string, meta map[string]string) {
	t.Helper()
	if _, err := b.PutObject("test", key, meta, strings.NewReader(body), int64(len(body)), nil); err != nil {
		t.Fatal(err)
	}
}

func (b taggingBackend) assertTagging(t *testing.T, key string, versionID gofakes3.VersionID, want string) {
	t.Helper()
	tags, version, err := b.GetObjectTagging("test", key, versionID)
	if err != nil {
		t.Fatalf("GetObjectTagging(%q, %q): %v", key, versionID, err)
	}
	if tags != want || version != "" {
		t.Fatalf("GetObjectTagging(%q, %q) = %q, %q; want %q and no version", key, versionID, tags, version, want)
	}
}

// SetObjectTagging changes the tags of an object and nothing else. The file
// with the contents keeps its modification time, which is the modification
// time of the object.
func TestSetObjectTaggingInPlace(t *testing.T) {
	for _, b := range taggingBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			b.put(t, "dir/k", "hello", map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": "old=1"})
			b.put(t, "other", "other", map[string]string{"X-Amz-Tagging": "other=1"})

			before, err := b.HeadObject("test", "dir/k")
			if err != nil {
				t.Fatal(err)
			}
			statBefore, err := b.dataFs.Stat(filepath.FromSlash("dir/k"))
			if err != nil {
				t.Fatal(err)
			}
			b.assertTagging(t, "dir/k", "", "old=1")

			// Writing the file again would give it the time of the write.
			time.Sleep(20 * time.Millisecond)
			for _, versionID := range []gofakes3.VersionID{"", "null"} {
				tags := "new=" + string(versionID)
				version, err := b.SetObjectTagging("test", "dir/k", versionID, tags)
				if err != nil {
					t.Fatal(err)
				}
				if version != "" {
					t.Fatalf("SetObjectTagging returned version %q", version)
				}
				b.assertTagging(t, "dir/k", "", tags)
				b.assertTagging(t, "dir/k", "null", tags)

				after, err := b.GetObject("test", "dir/k", nil)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(after.Contents)
				after.Contents.Close()
				if err != nil || string(body) != "hello" {
					t.Fatalf("got contents %q, %v", body, err)
				}
				if !reflect.DeepEqual(after.Metadata, map[string]string{"X-Amz-Meta-One": "1", "X-Amz-Tagging": tags}) {
					t.Fatalf("got metadata %v", after.Metadata)
				}
				if !reflect.DeepEqual(after.Hash, before.Hash) || after.Size != before.Size {
					t.Fatalf("SetObjectTagging changed the object:\nbefore: %+v\nafter:  %+v", before, after)
				}

				stat, err := b.dataFs.Stat(filepath.FromSlash("dir/k"))
				if err != nil {
					t.Fatal(err)
				}
				if !stat.ModTime().Equal(statBefore.ModTime()) || stat.Size() != statBefore.Size() {
					t.Fatalf("SetObjectTagging wrote the contents: modified %s, was %s", stat.ModTime(), statBefore.ModTime())
				}
			}

			b.assertTagging(t, "other", "", "other=1")

			if _, err := b.SetObjectTagging("test", "dir/k", "", ""); err != nil {
				t.Fatal(err)
			}
			b.assertTagging(t, "dir/k", "", "")
			if obj, err := b.HeadObject("test", "dir/k"); err != nil || obj.Metadata["X-Amz-Meta-One"] != "1" {
				t.Fatalf("got metadata %v and %v", obj.Metadata, err)
			}

			// The metadata is written to a file next to it, which is renamed.
			if b.metaDir != "" {
				err := filepath.WalkDir(b.metaDir, func(path string, d os.DirEntry, err error) error {
					if err == nil && strings.HasSuffix(d.Name(), metaTempSuffix) {
						t.Errorf("%s was left behind", path)
					}
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// The tags are found and replaced whatever the case of their metadata key.
func TestSetObjectTaggingKeyCase(t *testing.T) {
	for _, b := range taggingBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			b.put(t, "k", "hello", map[string]string{"x-amz-tagging": "old=1", "X-Amz-Meta-One": "1"})
			b.put(t, "nil", "hello", nil)

			b.assertTagging(t, "k", "", "old=1")
			b.assertTagging(t, "nil", "", "")

			for _, key := range []string{"k", "nil"} {
				if _, err := b.SetObjectTagging("test", key, "", "new=1"); err != nil {
					t.Fatal(err)
				}
				b.assertTagging(t, key, "", "new=1")
			}

			obj, err := b.HeadObject("test", "k")
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(obj.Metadata, map[string]string{"X-Amz-Tagging": "new=1", "X-Amz-Meta-One": "1"}) {
				t.Fatalf("got metadata %v", obj.Metadata)
			}
		})
	}
}

func TestObjectTaggingErrors(t *testing.T) {
	for _, b := range taggingBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			b.put(t, "dir/k", "hello", map[string]string{"X-Amz-Tagging": "old=1"})

			for _, tc := range []struct {
				name        string
				bucket, key string
				versionID   gofakes3.VersionID
				code        gofakes3.ErrorCode
			}{
				{"a missing bucket", "missing", "dir/k", "", gofakes3.ErrNoSuchBucket},
				{"a missing key", "test", "missing", "", gofakes3.ErrNoSuchKey},
				{"the null version of a missing key", "test", "missing", "null", gofakes3.ErrNoSuchKey},
				{"a directory", "test", "dir", "", gofakes3.ErrNoSuchKey},
				// The backends have no versions.
				{"a version", "test", "dir/k", "3/VERSION", gofakes3.ErrNotImplemented},
			} {
				if _, _, err := b.GetObjectTagging(tc.bucket, tc.key, tc.versionID); !gofakes3.HasErrorCode(err, tc.code) {
					t.Errorf("GetObjectTagging of %s: expected %s, got %v", tc.name, tc.code, err)
				}
				if _, err := b.SetObjectTagging(tc.bucket, tc.key, tc.versionID, "k=v"); !gofakes3.HasErrorCode(err, tc.code) {
					t.Errorf("SetObjectTagging of %s: expected %s, got %v", tc.name, tc.code, err)
				}
			}

			if _, err := b.HeadObject("test", "missing"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
				t.Fatalf("a tagging request created the object: %v", err)
			}
			b.assertTagging(t, "dir/k", "", "old=1")
		})
	}
}

// The single bucket backend serves files that it did not write and has no
// metadata for. They can be tagged like any other object.
func TestSetObjectTaggingForeignFile(t *testing.T) {
	fs := afero.NewMemMapFs()
	if err := afero.WriteFile(fs, "foreign", []byte("hello"), 0666); err != nil {
		t.Fatal(err)
	}
	single, err := SingleBucket("test", fs, nil)
	if err != nil {
		t.Fatal(err)
	}

	if tags, _, err := single.GetObjectTagging("test", "foreign", ""); err != nil || tags != "" {
		t.Fatalf("got %q and %v", tags, err)
	}
	if _, err := single.SetObjectTagging("test", "foreign", "", "k=v"); err != nil {
		t.Fatal(err)
	}
	if tags, _, err := single.GetObjectTagging("test", "foreign", ""); err != nil || tags != "k=v" {
		t.Fatalf("got %q and %v", tags, err)
	}

	obj, err := single.GetObject("test", "foreign", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(obj.Contents)
	obj.Contents.Close()
	if err != nil || string(body) != "hello" {
		t.Fatalf("got contents %q, %v", body, err)
	}
	if gofakes3.FormatETag(obj.Hash) != `"5d41402abc4b2a76b9719d911017c592"` { // md5("hello")
		t.Fatalf("got ETag %s", gofakes3.FormatETag(obj.Hash))
	}
}

// saveMeta replaces the metadata of an object as a whole, or not at all.
func TestSaveMetaKeepsMetadataWhenWriteFails(t *testing.T) {
	dir := t.TempDir()
	osFs, err := FsPath(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	ms := newMetaStore(osFs, modTimeFsCalc(osFs))
	path := ms.metaPath("bucket", "dir/object")
	stored := filepath.Join(dir, path.FilePath())

	first := &Metadata{File: "dir/object", Size: 5, Hash: []byte("hash"), Meta: map[string]string{"X-Amz-Tagging": "old=1"}}
	if err := ms.saveMeta(path, first); err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(stored)
	if err != nil {
		t.Fatal(err)
	}

	// The file that is written first cannot be created where a directory is.
	if err := os.Mkdir(stored+metaTempSuffix, 0777); err != nil {
		t.Fatal(err)
	}
	second := &Metadata{File: "dir/object", Size: 5, Hash: []byte("hash"), Meta: map[string]string{"X-Amz-Tagging": "new=1"}}
	if err := ms.saveMeta(path, second); err == nil {
		t.Fatal("saveMeta succeeded without writing")
	}
	if got, err := os.ReadFile(stored); err != nil || string(got) != string(want) {
		t.Fatalf("the failed write changed the metadata to %q, %v", got, err)
	}

	// saveMeta may have cleared the path of its file already.
	if err := os.RemoveAll(stored + metaTempSuffix); err != nil {
		t.Fatal(err)
	}
	if err := ms.saveMeta(path, second); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(stored); err != nil || !strings.Contains(string(got), "new=1") {
		t.Fatalf("got metadata %q, %v", got, err)
	}
	entries, err := os.ReadDir(filepath.Dir(stored))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("the metadata directory has %d entries, want the metadata alone", len(entries))
	}
}
