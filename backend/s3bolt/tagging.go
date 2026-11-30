package s3bolt

import (
	bolt "go.etcd.io/bbolt"
	"gopkg.in/mgo.v2/bson"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/internal/s3tag"
)

var _ gofakes3.TaggingBackend = &Backend{}

// GetObjectTagging returns the tags of an object. The backend is not
// versioned, so an object is its own null version and has no other.
func (db *Backend) GetObjectTagging(bucketName, objectName string, versionID gofakes3.VersionID) (tags string, resolved gofakes3.VersionID, err error) {
	if versionID != "" && versionID != "null" {
		return "", "", gofakes3.ErrNotImplemented
	}

	err = db.bolt.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(bucketName))
		if b == nil {
			return gofakes3.BucketNotFound(bucketName)
		}

		t, err := loadObject(b, bucketName, objectName)
		if err != nil {
			return err
		}
		tags = s3tag.Get(t.Metadata)
		return nil
	})
	if err != nil {
		return "", "", err
	}
	return tags, "", nil
}

// SetObjectTagging replaces the tags of an object in one transaction. The
// contents, the hash and the modification time are stored again as they were.
func (db *Backend) SetObjectTagging(bucketName, objectName string, versionID gofakes3.VersionID, tags string) (gofakes3.VersionID, error) {
	if versionID != "" && versionID != "null" {
		return "", gofakes3.ErrNotImplemented
	}

	return "", db.bolt.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte(bucketName))
		if b == nil {
			return gofakes3.BucketNotFound(bucketName)
		}

		t, err := loadObject(b, bucketName, objectName)
		if err != nil {
			return err
		}
		t.Metadata = s3tag.Set(t.Metadata, tags)

		data, err := bson.Marshal(t)
		if err != nil {
			return err
		}
		return b.Put([]byte(objectName), data)
	})
}
