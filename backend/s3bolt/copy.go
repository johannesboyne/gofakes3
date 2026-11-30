package s3bolt

import (
	"encoding/base64"

	bolt "go.etcd.io/bbolt"
	"gopkg.in/mgo.v2/bson"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/internal/s3io"
)

var _ gofakes3.SnapshotCopyBackend = &Backend{}

// CopyObjectSnapshot copies an object in one transaction: the source is read
// once, and nothing is written to it or to the destination in between.
func (db *Backend) CopyObjectSnapshot(req gofakes3.CopyRequest) (result gofakes3.CopyObjectResult, srcVersionID, dstVersionID gofakes3.VersionID, err error) {
	mod := db.timeSource.Now()

	err = db.bolt.Update(func(tx *bolt.Tx) error {
		src := tx.Bucket([]byte(req.SrcBucket))
		if src == nil {
			return gofakes3.BucketNotFound(req.SrcBucket)
		}
		dst := tx.Bucket([]byte(req.DstBucket))
		if dst == nil {
			return gofakes3.BucketNotFound(req.DstBucket)
		}

		// The hash and the contents of t are valid until the transaction
		// ends. Nothing of them is kept: they are stored again below, and the
		// ETag is formatted here.
		t, err := loadObject(src, req.SrcBucket, req.SrcKey)
		if err != nil {
			return err
		}

		meta, err := req.Prepare(&gofakes3.Object{
			Name:     req.SrcKey,
			Hash:     t.Hash,
			Metadata: t.Metadata,
			Size:     t.Size,
			Contents: s3io.NoOpReadCloser{},
		})
		if err != nil {
			return err
		}

		if req.Dest != nil {
			info, err := db.getConditionalObjectInfo(dst, req.DstKey)
			if err != nil {
				return err
			}
			if err := req.Dest.Check(info.Exists, gofakes3.FormatETag(info.Hash)); err != nil {
				return err
			}
		}

		var checksumVal string
		if req.ChecksumHeader != "" {
			checksum := gofakes3.NewChecksumHash(req.ChecksumHeader)
			if checksum == nil {
				return gofakes3.ErrorInvalidArgument("x-amz-checksum-algorithm", req.ChecksumHeader, "Unknown checksum algorithm")
			}
			checksum.Write(t.Contents)
			checksumVal = base64.StdEncoding.EncodeToString(checksum.Sum(nil))
			if meta == nil {
				meta = map[string]string{}
			}
			meta[req.ChecksumHeader] = checksumVal
		}

		data, err := bson.Marshal(&boltObject{
			Name:         req.DstKey,
			Metadata:     meta,
			Size:         t.Size,
			LastModified: mod,
			Contents:     t.Contents,
			Hash:         t.Hash,
		})
		if err != nil {
			return err
		}
		if err := dst.Put([]byte(req.DstKey), data); err != nil {
			return err
		}

		result = gofakes3.CopyObjectResult{
			ETag:         gofakes3.FormatETag(t.Hash),
			LastModified: gofakes3.NewContentTime(mod),
		}
		if checksumVal != "" {
			result.SetChecksum(req.ChecksumHeader, checksumVal)
		}
		return nil
	})
	if err != nil {
		return gofakes3.CopyObjectResult{}, "", "", err
	}
	return result, "", "", nil
}
