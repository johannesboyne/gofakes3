package s3mem

import (
	"encoding/base64"

	"github.com/johannesboyne/gofakes3"
)

var _ gofakes3.SnapshotCopyBackend = &Backend{}

// CopyObjectSnapshot copies the current version of an object. For a self-copy
// (same bucket and key), the backend write lock is held across both source and
// destination checks so source and destination preconditions always evaluate
// against the same revision. For cross-key copies, the source snapshot is
// immutable once read under the read lock.
func (db *Backend) CopyObjectSnapshot(req gofakes3.CopyRequest) (result gofakes3.CopyObjectResult, srcVersionID, dstVersionID gofakes3.VersionID, err error) {
	isSelf := req.SrcBucket == req.DstBucket && req.SrcKey == req.DstKey

	var src *bucketData
	var srcObj *gofakes3.Object
	var meta map[string]string

	if isSelf {
		db.lock.Lock()
		defer db.lock.Unlock()

		src, srcObj, err = db.copySource(req)
		if err != nil {
			return result, "", "", err
		}
		meta, err = req.Prepare(srcObj)
		if err != nil {
			return result, "", "", err
		}
	} else {
		db.lock.RLock()
		src, srcObj, err = db.copySource(req)
		db.lock.RUnlock()
		if err != nil {
			return result, "", "", err
		}
		meta, err = req.Prepare(srcObj)
		if err != nil {
			return result, "", "", err
		}

		db.lock.Lock()
		defer db.lock.Unlock()
	}

	bucket := db.buckets[req.DstBucket]
	if bucket == nil {
		return result, "", "", gofakes3.BucketNotFound(req.DstBucket)
	}

	if req.Dest != nil {
		info, err := db.getConditionalObjectInfo(bucket, req.DstKey)
		if err != nil {
			return result, "", "", err
		}
		if err := req.Dest.Check(info.Exists, gofakes3.FormatETag(info.Hash)); err != nil {
			return result, "", "", err
		}
	}

	var checksumVal string
	if req.ChecksumHeader != "" {
		checksum := gofakes3.NewChecksumHash(req.ChecksumHeader)
		if checksum == nil {
			return result, "", "", gofakes3.ErrorInvalidArgument("x-amz-checksum-algorithm", req.ChecksumHeader, "Unknown checksum algorithm")
		}
		checksum.Write(src.body)
		checksumVal = base64.StdEncoding.EncodeToString(checksum.Sum(nil))
		if meta == nil {
			meta = map[string]string{}
		}
		meta[req.ChecksumHeader] = checksumVal
	}

	// The contents are shared with the source: they are not written to.
	item := &bucketData{
		name:         req.DstKey,
		body:         src.body,
		hash:         src.hash,
		metadata:     meta,
		lastModified: db.timeSource.Now(),
	}
	bucket.put(req.DstKey, item)

	result = gofakes3.CopyObjectResult{
		ETag:         gofakes3.FormatETag(src.hash),
		LastModified: gofakes3.NewContentTime(item.lastModified),
	}
	if checksumVal != "" {
		result.SetChecksum(req.ChecksumHeader, checksumVal)
	}
	return result, srcObj.VersionID, bucket.resolvedVersionID(item), nil
}

// copySource returns the current version of the source of a copy, and the
// object that describes it. It assumes the backend's lock is acquired.
func (db *Backend) copySource(req gofakes3.CopyRequest) (*bucketData, *gofakes3.Object, error) {
	bucket := db.buckets[req.SrcBucket]
	if bucket == nil {
		return nil, nil, gofakes3.BucketNotFound(req.SrcBucket)
	}
	if db.buckets[req.DstBucket] == nil {
		return nil, nil, gofakes3.BucketNotFound(req.DstBucket)
	}

	ver, err := bucket.objectVersion(req.SrcKey, "")
	if err != nil {
		return nil, nil, err
	}
	obj, err := bucket.toObject(ver, nil, false)
	if err != nil {
		return nil, nil, err
	}
	return ver, obj, nil
}
