package s3afero

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"hash/fnv"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/spf13/afero"
)

type Metadata struct {
	File    string
	ModTime time.Time
	Size    int64
	Hash    []byte
	Meta    map[string]string
}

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
	// Keep the filename within the 255-byte NAME_MAX limit on POSIX file
	// systems (222 + "-" + 32-char hex hash = 255) while preserving legacy
	// filenames for all keys up to 222 bytes and hashing the full key above.
	const maxPrefixLen = 222
	if len(object) > maxPrefixLen {
		n := maxPrefixLen
		for n > 0 && !utf8.RuneStart(object[n]) {
			n--
		}
		object = object[:n]
	}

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

// stageMeta marshals and writes metadata to a temporary file next to its final
// location, ready to be renamed into place.
func (ms *metaStore) stageMeta(path metaPath, meta *Metadata) (tmpName, fullPath string, err error) {
	bts, err := json.Marshal(meta)
	if err != nil {
		return "", "", err
	}

	fullPath = path.FilePath()
	dir := filepath.Dir(fullPath)
	if err := ms.fs.MkdirAll(dir, 0777); err != nil {
		return "", "", err
	}

	perm, existed := existingPerm(ms.fs, fullPath)
	tmpName, err = writeTemp(ms.fs, dir, metaTempPattern, perm, existed, bytes.NewReader(bts))
	if err != nil {
		return "", "", err
	}
	return tmpName, fullPath, nil
}

// saveMeta stores the metadata of an object. It writes a new file next to the
// stored metadata and renames it over that, so a write that fails or stops
// halfway leaves the previous metadata as it was.
func (ms *metaStore) saveMeta(path metaPath, meta *Metadata) error {
	tmpName, fullPath, err := ms.stageMeta(path, meta)
	if err != nil {
		return err
	}
	return publish(ms.fs, tmpName, fullPath)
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
