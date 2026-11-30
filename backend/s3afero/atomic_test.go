package s3afero

import (
	"bytes"
	"crypto/md5"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/spf13/afero"

	"github.com/johannesboyne/gofakes3"
)

// assertNoTempFiles checks that none of the files that are written before
// they are renamed into place is left where the contents are.
func (b taggingBackend) assertNoTempFiles(t *testing.T) {
	t.Helper()
	err := afero.Walk(b.dataFs, ".", func(path string, info os.FileInfo, err error) error {
		if err == nil && strings.HasSuffix(info.Name(), ".tmp") {
			t.Errorf("%s was left behind", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if b.metaDir == "" {
		return
	}
	err = filepath.WalkDir(b.metaDir, func(path string, d os.DirEntry, err error) error {
		if err == nil && strings.HasSuffix(d.Name(), ".tmp") {
			t.Errorf("%s was left behind", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (b taggingBackend) get(t *testing.T, key string) (string, *gofakes3.Object) {
	t.Helper()
	obj, err := b.GetObject("test", key, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(obj.Contents)
	obj.Contents.Close()
	if err != nil {
		t.Fatal(err)
	}
	return string(body), obj
}

// An object that is replaced stays what it was for a reader that has it
// open. Writing over its file would give the reader the new contents, or a
// part of them, with the hash of the old.
func TestPutObjectKeepsOpenReader(t *testing.T) {
	for _, b := range taggingBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			first := strings.Repeat("first contents ", 5000)
			second := strings.Repeat("other contents ", 5000)
			b.put(t, "dir/k", first, map[string]string{"X-Amz-Meta-Gen": "first"})

			obj, err := b.GetObject("test", "dir/k", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer obj.Contents.Close()

			// The same size, a shorter one and none at all.
			for _, replacement := range []string{second, "short", ""} {
				b.put(t, "dir/k", replacement, map[string]string{"X-Amz-Meta-Gen": "second"})
				if got, _ := b.get(t, "dir/k"); got != replacement {
					t.Fatalf("after the PUT the object has %d bytes, want %d", len(got), len(replacement))
				}
			}

			got, err := io.ReadAll(obj.Contents)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != first {
				t.Fatalf("the reader that was open got %d bytes that are not the object it opened", len(got))
			}
			if sum := md5.Sum(got); !bytes.Equal(sum[:], obj.Hash) || obj.Metadata["X-Amz-Meta-Gen"] != "first" {
				t.Fatalf("the reader that was open has the hash %x and the metadata %v", obj.Hash, obj.Metadata)
			}
			b.assertNoTempFiles(t)
		})
	}
}

// failingReader returns an error after its data.
type failingReader struct {
	data io.Reader
	err  error
}

func (r *failingReader) Read(p []byte) (int, error) {
	n, err := r.data.Read(p)
	if err == io.EOF {
		err = r.err
	}
	return n, err
}

// A PUT whose contents cannot be read to their end, as when the digest of a
// request does not match, leaves the object that was there.
func TestPutObjectFailedRead(t *testing.T) {
	failed := errors.New("the body ended early")

	for _, b := range taggingBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			b.put(t, "dir/k", "hello", map[string]string{"X-Amz-Meta-Gen": "first", "X-Amz-Tagging": "old=1"})

			for _, key := range []string{"dir/k", "new/k"} {
				input := &failingReader{data: strings.NewReader(strings.Repeat("x", 100000)), err: failed}
				if _, err := b.PutObject("test", key, map[string]string{"X-Amz-Meta-Gen": "second"}, input, 200000, nil); !errors.Is(err, failed) {
					t.Fatalf("PutObject of %s: got %v, want the error of the reader", key, err)
				}
			}

			body, obj := b.get(t, "dir/k")
			if body != "hello" || !reflect.DeepEqual(obj.Metadata, map[string]string{"X-Amz-Meta-Gen": "first", "X-Amz-Tagging": "old=1"}) {
				t.Fatalf("the failed PUT left %q with the metadata %v", body, obj.Metadata)
			}
			if _, err := b.HeadObject("test", "new/k"); !gofakes3.HasErrorCode(err, gofakes3.ErrNoSuchKey) {
				t.Fatalf("the failed PUT created the object: %v", err)
			}
			b.assertNoTempFiles(t)

			list, err := b.ListBucket("test", nil, gofakes3.ListBucketPage{})
			if err != nil {
				t.Fatal(err)
			}
			if len(list.Contents) != 1 || list.Contents[0].Key != "dir/k" {
				t.Fatalf("the bucket lists %d objects, want the one that was there", len(list.Contents))
			}
		})
	}
}

// The files that are written before they are renamed into place have short
// names of their own, and metadata filenames stay bounded well under 255 bytes
// even for long keys (including 220-byte and 223-byte keys).
func TestLongKey(t *testing.T) {
	for _, b := range taggingBackends(t) {
		t.Run(b.name, func(t *testing.T) {
			for _, length := range []int{220, 222, 223} {
				key := strings.Repeat("k", length)
				if name := newMetaStore(afero.NewMemMapFs(), nil).metaPath("test", key).object; len(name) > 255 {
					t.Fatalf("the metadata of the %d-byte key has a name of %d bytes", length, len(name))
				}

				b.put(t, key, "hello", map[string]string{"X-Amz-Tagging": "a=1"})
				b.assertTagging(t, key, "", "a=1")

				if _, err := b.SetObjectTagging("test", key, "", "b=2"); err != nil {
					t.Fatalf("SetObjectTagging: %v", err)
				}
				b.assertTagging(t, key, "", "b=2")

				b.put(t, key, "replaced", map[string]string{"X-Amz-Tagging": "c=3"})
				if body, _ := b.get(t, key); body != "replaced" {
					t.Fatalf("got %q", body)
				}
				b.assertTagging(t, key, "", "c=3")

				if _, err := b.CopyObject("test", key, "test", key, map[string]string{"X-Amz-Tagging": "d=4"}); err != nil {
					t.Fatalf("CopyObject: %v", err)
				}
				b.assertTagging(t, key, "", "d=4")
			}
			b.assertNoTempFiles(t)
		})
	}
}

// renameFailFs is a file system on which nothing can be renamed.
type renameFailFs struct {
	afero.Fs
	failed error
}

func (fs renameFailFs) Rename(oldname, newname string) error { return fs.failed }

// saveMeta replaces the metadata of an object as a whole, or not at all.
func TestSaveMetaKeepsMetadataWhenRenameFails(t *testing.T) {
	failed := errors.New("rename failed")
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
	if info, err := os.Stat(stored); err != nil || info.Mode().Perm()&0400 == 0 {
		t.Fatalf("the metadata has the mode %v, %v", info.Mode(), err)
	}

	second := &Metadata{File: "dir/object", Size: 5, Hash: []byte("hash"), Meta: map[string]string{"X-Amz-Tagging": "new=1"}}
	broken := newMetaStore(renameFailFs{Fs: osFs, failed: failed}, modTimeFsCalc(osFs))
	if err := broken.saveMeta(path, second); !errors.Is(err, failed) {
		t.Fatalf("saveMeta: got %v, want the error of the rename", err)
	}
	if got, err := os.ReadFile(stored); err != nil || string(got) != string(want) {
		t.Fatalf("the failed write changed the metadata to %q, %v", got, err)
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

// The file of an object is created with the mode that a file gets by
// default, not with the mode of a temporary file, which only its owner reads.
func TestPutObjectFileMode(t *testing.T) {
	dir := t.TempDir()
	osFs, err := FsPath(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	single, err := SingleBucket("test", osFs, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := single.PutObject("test", "k", nil, strings.NewReader("hello"), 5, nil); err != nil {
		t.Fatal(err)
	}

	plain := filepath.Join(dir, "plain")
	if err := os.WriteFile(plain, nil, 0666); err != nil {
		t.Fatal(err)
	}
	want, err := os.Stat(plain)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.Stat(filepath.Join(dir, "k"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Mode() != want.Mode() {
		t.Fatalf("the file of the object has the mode %v, and a file written to the directory has %v", got.Mode(), want.Mode())
	}

	// Overwriting an existing file preserves permissions (both stricter 0600
	// and broader 0664 regardless of umask).
	for _, perm := range []os.FileMode{0600, 0664} {
		if err := os.Chmod(filepath.Join(dir, "k"), perm); err != nil {
			t.Fatal(err)
		}
		if _, err := single.PutObject("test", "k", nil, strings.NewReader("world"), 5, nil); err != nil {
			t.Fatal(err)
		}
		got, err = os.Stat(filepath.Join(dir, "k"))
		if err != nil {
			t.Fatal(err)
		}
		if got.Mode().Perm() != perm {
			t.Fatalf("overwrite changed mode to %o, want %o", got.Mode().Perm(), perm)
		}
	}
}

// If publishing metadata fails during PutObject, the previous object bytes and
// tags stay intact.
func TestPutObjectRollsBackWhenMetaRenameFails(t *testing.T) {
	dir := t.TempDir()
	metaDir := t.TempDir()
	osFs, err := FsPath(dir, 0)
	if err != nil {
		t.Fatal(err)
	}
	osMetaFs, err := FsPath(metaDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	single, err := SingleBucket("test", osFs, osMetaFs)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := single.PutObject("test", "k", map[string]string{"X-Amz-Tagging": "a=1"}, strings.NewReader("original"), 8, nil); err != nil {
		t.Fatal(err)
	}

	failed := errors.New("meta rename failed")
	single.metaStore.fs = renameFailFs{Fs: osMetaFs, failed: failed}
	if _, err := single.PutObject("test", "k", map[string]string{"X-Amz-Tagging": "b=2"}, strings.NewReader("replacement"), 11, nil); !errors.Is(err, failed) {
		t.Fatalf("expected %v, got %v", failed, err)
	}
	single.metaStore.fs = osMetaFs

	obj, err := single.GetObject("test", "k", nil)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(obj.Contents)
	obj.Contents.Close()
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "original" {
		t.Fatalf("body after failed meta rename = %q, want original", body)
	}
	if obj.Metadata["X-Amz-Tagging"] != "a=1" {
		t.Fatalf("tags after failed meta rename = %q, want a=1", obj.Metadata["X-Amz-Tagging"])
	}
}
