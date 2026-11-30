package s3afero

import (
	"encoding/hex"
	"encoding/json"
	"hash/fnv"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/afero"
)

type Metadata struct {
	File    string
	ModTime time.Time
	Size    int64
	Hash    []byte
	Meta    map[string]string
}

// metaTempSuffix ends the name of the file that saveMeta writes before it
// renames it into place. Metadata file names end in a hash, so the two cannot
// be confused.
const metaTempSuffix = ".tmp"

type metaPath struct {
	bucket string
	object string
}

func (mp metaPath) FilePath() string {
	return filepath.Join(mp.bucket, mp.object)
}

type metaStore struct {
	fs          afero.Fs
	modTimeCalc modTimeCalc
	modTimeRes  time.Duration
}

func newMetaStore(fs afero.Fs, modTimeCalc modTimeCalc) *metaStore {
	b := &metaStore{
		fs:          fs,
		modTimeCalc: modTimeCalc,
		modTimeRes:  -1,
	}
	return b
}

func (ms *metaStore) getModTimeRes() (dur time.Duration, err error) {
	if ms.modTimeRes < 0 {
		ms.modTimeRes, err = ms.modTimeCalc()
		if err != nil {
			return -1, err
		}
	}
	return ms.modTimeRes, nil
}

func (ms *metaStore) metaPath(bucket string, object string) metaPath {
	// FIXME: may need to add path segments but that may be a thing of the past:
	// https://stackoverflow.com/questions/466521/how-many-files-can-i-put-in-a-directory
	h := fnv.New128a()
	h.Write([]byte(object))
	object = strings.Replace(object, "/", "_", -1)
	object = strings.Replace(object, "\\", "_", -1)

	return metaPath{bucket, object + "-" + hex.EncodeToString(h.Sum(nil))}
}

func (ms *metaStore) loadMeta(bucket string, object string, size int64, mtime time.Time) (*Metadata, error) {
	metaPath := ms.metaPath(bucket, object)
	fullPath := metaPath.FilePath()

	bts, err := afero.ReadFile(ms.fs, fullPath)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}

	var meta Metadata
	if len(bts) > 0 {
		if err := json.Unmarshal(bts, &meta); err != nil {
			return nil, err
		}
	}

	modRes, err := ms.getModTimeRes()
	if err != nil {
		return nil, err
	}

	modDiff := mtime.Sub(meta.ModTime)
	if len(meta.Hash) == 0 || meta.Size != size || modDiff < -modRes || modDiff > modRes {
		meta.Size = size
		meta.ModTime = mtime
		meta.Hash, err = hashFile(ms.fs, fullPath)
		if err != nil {
			return nil, err
		}
		if err := ms.saveMeta(metaPath, &meta); err != nil {
			return nil, err
		}
	}

	return &meta, nil
}

// saveMeta stores the metadata of an object. It writes a sibling file and
// renames that over the stored metadata, so a write that fails or stops
// halfway leaves the previous metadata as it was.
//
// The sibling has a fixed name: every caller holds the lock of its backend.
func (ms *metaStore) saveMeta(path metaPath, meta *Metadata) error {
	bts, err := json.Marshal(meta)
	if err != nil {
		return err
	}

	fullPath := path.FilePath()
	if err := ms.fs.MkdirAll(filepath.Dir(fullPath), 0777); err != nil {
		return err
	}

	tmpPath := fullPath + metaTempSuffix
	if err := afero.WriteFile(ms.fs, tmpPath, bts, 0666); err != nil {
		ms.fs.Remove(tmpPath)
		return err
	}
	if err := ms.fs.Rename(tmpPath, fullPath); err != nil {
		ms.fs.Remove(tmpPath)
		return err
	}
	return nil
}

func (ms *metaStore) deleteMeta(path metaPath) error {
	if err := ms.fs.Remove(path.FilePath()); os.IsNotExist(err) {
		return nil
	} else {
		return err
	}
}

func (ms *metaStore) deleteBucket(bucket string) error {
	if err := ms.fs.RemoveAll(bucket); os.IsNotExist(err) {
		return nil
	} else {
		return err
	}
}
