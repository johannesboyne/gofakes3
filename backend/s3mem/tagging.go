package s3mem

import (
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/internal/s3tag"
)

var _ gofakes3.TaggingBackend = &Backend{}

// GetObjectTagging returns the tags of a version of an object.
func (db *Backend) GetObjectTagging(bucketName, objectName string, versionID gofakes3.VersionID) (string, gofakes3.VersionID, error) {
	db.lock.RLock()
	defer db.lock.RUnlock()

	bucket := db.buckets[bucketName]
	if bucket == nil {
		return "", "", gofakes3.BucketNotFound(bucketName)
	}

	ver, err := bucket.taggingVersion(objectName, versionID)
	if err != nil {
		return "", "", err
	}

	return s3tag.Get(ver.metadata), bucket.resolvedVersionID(ver), nil
}

// SetObjectTagging replaces the tags of a version of an object in place: it
// creates no version and leaves the contents and the modification time alone.
func (db *Backend) SetObjectTagging(bucketName, objectName string, versionID gofakes3.VersionID, tags string) (gofakes3.VersionID, error) {
	db.lock.Lock()
	defer db.lock.Unlock()

	bucket := db.buckets[bucketName]
	if bucket == nil {
		return "", gofakes3.BucketNotFound(bucketName)
	}

	ver, err := bucket.taggingVersion(objectName, versionID)
	if err != nil {
		return "", err
	}

	// Objects handed out earlier share the stored map and are read without
	// the lock, so the map is replaced rather than changed.
	ver.metadata = s3tag.Set(ver.metadata, tags)

	return bucket.resolvedVersionID(ver), nil
}

// taggingVersion returns the version of an object that a tagging request
// addresses. A delete marker has no tags: one that is the current version
// hides the object, and one that the request names is refused.
func (b *bucket) taggingVersion(objectName string, versionID gofakes3.VersionID) (*bucketData, error) {
	ver, err := b.objectVersion(objectName, versionID)
	if err != nil {
		return nil, err
	}
	if ver.deleteMarker {
		return nil, gofakes3.ErrMethodNotAllowed
	}
	return ver, nil
}
