package s3mem

import (
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/internal/s3tag"
)

// nullVersionID is how a request names the version of an object that was
// written while versioning was not enabled for its bucket.
const nullVersionID gofakes3.VersionID = "null"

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
// addresses: the current version if versionID is empty, the null version if
// it is "null", and the version with that ID otherwise.
func (b *bucket) taggingVersion(objectName string, versionID gofakes3.VersionID) (*bucketData, error) {
	obj := b.object(objectName)
	if obj == nil {
		return nil, gofakes3.KeyNotFound(objectName)
	}

	if versionID == "" {
		if obj.data == nil || obj.data.deleteMarker {
			return nil, gofakes3.KeyNotFound(objectName)
		}
		return obj.data, nil
	}

	var ver *bucketData
	if versionID == nullVersionID {
		ver = obj.nullVersion()
	} else {
		ver = obj.version(versionID)
	}
	if ver == nil {
		return nil, gofakes3.ErrNoSuchVersion
	}
	if ver.deleteMarker {
		return nil, gofakes3.ErrMethodNotAllowed
	}
	return ver, nil
}

// resolvedVersionID returns the version ID that S3 reports for ver. The
// generated ID of a null version is internal.
func (b *bucket) resolvedVersionID(ver *bucketData) gofakes3.VersionID {
	if !ver.nullVersion {
		return ver.versionID
	}
	if b.versioning == gofakes3.VersioningNone {
		return ""
	}
	return nullVersionID
}

// nullVersion returns the null version of the object, or nil if it has none.
// The current version is looked at first; among the older ones, the most
// recent wins.
func (b *bucketObject) nullVersion() *bucketData {
	if b.data != nil && b.data.nullVersion {
		return b.data
	}
	if b.versions == nil {
		return nil
	}

	var found *bucketData
	iter := b.versions.Iterator()
	defer iter.Close()
	for iter.Next() {
		if ver := iter.Value().(*bucketData); ver.nullVersion {
			found = ver
		}
	}
	return found
}

// version returns the version of the object with the given ID, or nil if
// there is none. A null version cannot be addressed by its generated ID.
func (b *bucketObject) version(versionID gofakes3.VersionID) *bucketData {
	if b.data != nil && !b.data.nullVersion && b.data.versionID == versionID {
		return b.data
	}
	if b.versions == nil {
		return nil
	}

	versionIface, _ := b.versions.Get(versionID)
	if ver, ok := versionIface.(*bucketData); ok && !ver.nullVersion {
		return ver
	}
	return nil
}
