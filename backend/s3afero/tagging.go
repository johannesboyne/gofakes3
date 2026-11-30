package s3afero

import (
	"os"
	"path"
	"path/filepath"

	"github.com/spf13/afero"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/internal/s3tag"
)

var _ gofakes3.TaggingBackend = &SingleBucketBackend{}
var _ gofakes3.TaggingBackend = &MultiBucketBackend{}

// GetObjectTagging returns the tags of an object. The backend is not
// versioned, so an object is its own null version and has no other.
func (db *SingleBucketBackend) GetObjectTagging(bucketName, objectName string, versionID gofakes3.VersionID) (string, gofakes3.VersionID, error) {
	if !unversioned(versionID) {
		return "", "", gofakes3.ErrNotImplemented
	}
	if bucketName != db.name {
		return "", "", gofakes3.BucketNotFound(bucketName)
	}

	db.lock.Lock()
	defer db.lock.Unlock()

	meta, err := db.taggingMetaLocked(bucketName, objectName)
	if err != nil {
		return "", "", err
	}
	return s3tag.Get(meta.Meta), "", nil
}

// SetObjectTagging replaces the tags of an object. Only its metadata is
// written; the file that holds the contents is not opened.
func (db *SingleBucketBackend) SetObjectTagging(bucketName, objectName string, versionID gofakes3.VersionID, tags string) (gofakes3.VersionID, error) {
	if !unversioned(versionID) {
		return "", gofakes3.ErrNotImplemented
	}
	if bucketName != db.name {
		return "", gofakes3.BucketNotFound(bucketName)
	}

	db.lock.Lock()
	defer db.lock.Unlock()

	meta, err := db.taggingMetaLocked(bucketName, objectName)
	if err != nil {
		return "", err
	}
	meta.Meta = s3tag.Set(meta.Meta, tags)

	return "", db.metaStore.saveMeta(db.metaStore.metaPath(bucketName, objectName), meta)
}

// taggingMetaLocked returns the metadata of an object that exists.
func (db *SingleBucketBackend) taggingMetaLocked(bucketName, objectName string) (*Metadata, error) {
	stat, err := db.fs.Stat(filepath.FromSlash(objectName))
	if os.IsNotExist(err) {
		return nil, gofakes3.KeyNotFound(objectName)
	} else if err != nil {
		return nil, err
	} else if stat.IsDir() {
		return nil, gofakes3.KeyNotFound(objectName)
	}

	return db.ensureMeta(bucketName, objectName, stat.Size(), stat.ModTime())
}

// GetObjectTagging returns the tags of an object. The backend is not
// versioned, so an object is its own null version and has no other.
func (db *MultiBucketBackend) GetObjectTagging(bucketName, objectName string, versionID gofakes3.VersionID) (string, gofakes3.VersionID, error) {
	if !unversioned(versionID) {
		return "", "", gofakes3.ErrNotImplemented
	}

	db.lock.Lock()
	defer db.lock.Unlock()

	meta, err := db.taggingMetaLocked(bucketName, objectName)
	if err != nil {
		return "", "", err
	}
	return s3tag.Get(meta.Meta), "", nil
}

// SetObjectTagging replaces the tags of an object. Only its metadata is
// written; the file that holds the contents is not opened.
func (db *MultiBucketBackend) SetObjectTagging(bucketName, objectName string, versionID gofakes3.VersionID, tags string) (gofakes3.VersionID, error) {
	if !unversioned(versionID) {
		return "", gofakes3.ErrNotImplemented
	}

	db.lock.Lock()
	defer db.lock.Unlock()

	meta, err := db.taggingMetaLocked(bucketName, objectName)
	if err != nil {
		return "", err
	}
	meta.Meta = s3tag.Set(meta.Meta, tags)

	return "", db.metaStore.saveMeta(db.metaStore.metaPath(bucketName, objectName), meta)
}

// taggingMetaLocked returns the metadata of an object that exists.
func (db *MultiBucketBackend) taggingMetaLocked(bucketName, objectName string) (*Metadata, error) {
	exists, err := afero.Exists(db.bucketFs, bucketName)
	if err != nil {
		return nil, err
	} else if !exists {
		return nil, gofakes3.BucketNotFound(bucketName)
	}

	fullPath := path.Join(bucketName, objectName)

	stat, err := db.bucketFs.Stat(filepath.FromSlash(fullPath))
	if os.IsNotExist(err) {
		return nil, gofakes3.KeyNotFound(objectName)
	} else if err != nil {
		return nil, err
	} else if stat.IsDir() {
		return nil, gofakes3.KeyNotFound(objectName)
	}

	return db.metaStore.loadMeta(bucketName, objectName, stat.Size(), stat.ModTime())
}

// unversioned reports whether a tagging request names the only version an
// object has in these backends: no version at all, or the null version.
func unversioned(versionID gofakes3.VersionID) bool {
	return versionID == "" || versionID == "null"
}
