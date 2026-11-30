package s3afero

import (
	"crypto/md5"
	"encoding/base64"
	"hash"
	"io"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/spf13/afero"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/internal/s3io"
)

var _ gofakes3.SnapshotCopyBackend = &SingleBucketBackend{}
var _ gofakes3.SnapshotCopyBackend = &MultiBucketBackend{}

// CopyObjectSnapshot copies an object while the backend is locked: nothing is
// written to the source between the look at its metadata and the end of the
// copy. The contents go from file to file without being held in memory.
func (db *SingleBucketBackend) CopyObjectSnapshot(req gofakes3.CopyRequest) (result gofakes3.CopyObjectResult, srcVersionID, dstVersionID gofakes3.VersionID, err error) {
	if req.SrcBucket != db.name {
		return result, "", "", gofakes3.BucketNotFound(req.SrcBucket)
	}
	if req.DstBucket != db.name {
		return result, "", "", gofakes3.BucketNotFound(req.DstBucket)
	}

	db.lock.Lock()
	defer db.lock.Unlock()

	result, err = copySnapshot(req, snapshotCopy{
		fs:      db.fs,
		srcPath: filepath.FromSlash(req.SrcKey),
		dstPath: filepath.FromSlash(req.DstKey),
		dirMode: 0777,
		srcMeta: func(size int64, mtime time.Time) (*Metadata, error) {
			return db.ensureMeta(req.SrcBucket, req.SrcKey, size, mtime)
		},
		dstInfo: func() (*gofakes3.ConditionalObjectInfo, error) {
			return db.getConditionalObjectInfo(req.DstBucket, req.DstKey)
		},
		metaFs: db.metaStore.fs,
		stageMeta: func(meta *Metadata) (string, string, error) {
			meta.File = req.DstKey
			return db.metaStore.stageMeta(db.metaStore.metaPath(req.DstBucket, req.DstKey), meta)
		},
	})
	return result, "", "", err
}

// CopyObjectSnapshot copies an object while the backend is locked: nothing is
// written to the source between the look at its metadata and the end of the
// copy. The contents go from file to file without being held in memory.
func (db *MultiBucketBackend) CopyObjectSnapshot(req gofakes3.CopyRequest) (result gofakes3.CopyObjectResult, srcVersionID, dstVersionID gofakes3.VersionID, err error) {
	db.lock.Lock()
	defer db.lock.Unlock()

	for _, bucket := range []string{req.SrcBucket, req.DstBucket} {
		exists, err := afero.Exists(db.bucketFs, bucket)
		if err != nil {
			return result, "", "", err
		} else if !exists {
			return result, "", "", gofakes3.BucketNotFound(bucket)
		}
	}

	dstPath := path.Join(req.DstBucket, req.DstKey)
	result, err = copySnapshot(req, snapshotCopy{
		fs:      db.bucketFs,
		srcPath: filepath.FromSlash(path.Join(req.SrcBucket, req.SrcKey)),
		dstPath: filepath.FromSlash(dstPath),
		dirMode: db.dirMode,
		srcMeta: func(size int64, mtime time.Time) (*Metadata, error) {
			return db.metaStore.loadMeta(req.SrcBucket, req.SrcKey, size, mtime)
		},
		dstInfo: func() (*gofakes3.ConditionalObjectInfo, error) {
			return db.getConditionalObjectInfo(req.DstBucket, req.DstKey)
		},
		metaFs: db.metaStore.fs,
		stageMeta: func(meta *Metadata) (string, string, error) {
			meta.File = dstPath
			return db.metaStore.stageMeta(db.metaStore.metaPath(req.DstBucket, req.DstKey), meta)
		},
	})
	return result, "", "", err
}

// snapshotCopy holds what the two backends do differently in a copy.
type snapshotCopy struct {
	// fs holds the contents, at srcPath and dstPath.
	fs               afero.Fs
	srcPath, dstPath string
	// dirMode is the mode for the directories that lead to dstPath.
	dirMode os.FileMode

	// srcMeta loads the metadata of the source, a file of the given size and
	// modification time.
	srcMeta func(size int64, mtime time.Time) (*Metadata, error)
	// dstInfo describes the destination for the conditions of the request.
	dstInfo func() (*gofakes3.ConditionalObjectInfo, error)
	// metaFs and stageMeta stage the destination metadata before publication.
	metaFs    afero.Fs
	stageMeta func(meta *Metadata) (tmpName, dstPath string, err error)
}

// copySnapshot is CopyObjectSnapshot for a backend that holds its lock.
func copySnapshot(req gofakes3.CopyRequest, c snapshotCopy) (result gofakes3.CopyObjectResult, err error) {
	src, err := c.fs.Open(c.srcPath)
	if os.IsNotExist(err) {
		return result, gofakes3.KeyNotFound(req.SrcKey)
	} else if err != nil {
		return result, err
	}
	srcOpen := true
	defer func() {
		if srcOpen {
			src.Close()
		}
	}()

	stat, err := src.Stat()
	if err != nil {
		return result, err
	} else if stat.IsDir() {
		return result, gofakes3.KeyNotFound(req.SrcKey)
	}

	srcMeta, err := c.srcMeta(stat.Size(), stat.ModTime())
	if err != nil {
		return result, err
	}

	meta, err := req.Prepare(&gofakes3.Object{
		Name:     req.SrcKey,
		Hash:     srcMeta.Hash,
		Metadata: srcMeta.Meta,
		Size:     stat.Size(),
		Contents: s3io.NoOpReadCloser{},
	})
	if err != nil {
		return result, err
	}

	if req.Dest != nil {
		info, err := c.dstInfo()
		if err != nil {
			return result, err
		}
		if err := req.Dest.Check(info.Exists, gofakes3.FormatETag(info.Hash)); err != nil {
			return result, err
		}
	}

	var checksum hash.Hash
	hasher := md5.New()
	hashes := []io.Writer{hasher}
	if req.ChecksumHeader != "" {
		if checksum = gofakes3.NewChecksumHash(req.ChecksumHeader); checksum == nil {
			return result, gofakes3.ErrorInvalidArgument("x-amz-checksum-algorithm", req.ChecksumHeader, "Unknown checksum algorithm")
		}
		hashes = append(hashes, checksum)
	}

	dstDir := filepath.Dir(c.dstPath)
	if dstDir != "." {
		if err := c.fs.MkdirAll(dstDir, c.dirMode); err != nil {
			return result, err
		}
	}

	// As in PutObject, the destination and its metadata are both staged and
	// published together. This also makes it safe to copy an object onto
	// itself: the source is read to its end before its name gets the copy.
	perm := existingPerm(c.fs, c.dstPath)
	tmpName, err := writeTemp(c.fs, dstDir, objectTempPattern, perm, src, hashes...)
	// Some systems do not replace a file that is open.
	srcOpen = false
	if closeErr := src.Close(); err == nil && closeErr != nil {
		c.fs.Remove(tmpName)
		err = closeErr
	}
	if err != nil {
		return result, err
	}

	dstStat, err := c.fs.Stat(tmpName)
	if err != nil {
		c.fs.Remove(tmpName)
		return result, err
	}

	if meta == nil {
		meta = map[string]string{}
	}
	var checksumVal string
	if checksum != nil {
		checksumVal = base64.StdEncoding.EncodeToString(checksum.Sum(nil))
		meta[req.ChecksumHeader] = checksumVal
	}

	// The hash is the one of the bytes that were copied.
	sum := hasher.Sum(nil)
	tmpMeta, dstMeta, err := c.stageMeta(&Metadata{
		Hash:    sum,
		Meta:    meta,
		Size:    dstStat.Size(),
		ModTime: dstStat.ModTime(),
	})
	if err != nil {
		c.fs.Remove(tmpName)
		return result, err
	}
	if err := publishPair(c.fs, tmpName, c.dstPath, c.metaFs, tmpMeta, dstMeta); err != nil {
		return result, err
	}

	result = gofakes3.CopyObjectResult{
		ETag:         gofakes3.FormatETag(sum),
		LastModified: gofakes3.NewContentTime(dstStat.ModTime()),
	}
	if checksumVal != "" {
		result.SetChecksum(req.ChecksumHeader, checksumVal)
	}
	return result, nil
}
