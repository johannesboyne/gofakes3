package s3afero

import (
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/spf13/afero"
)

// Patterns for the names of the files that contents and metadata are written
// to before they are renamed into place. The names are short: next to a long
// key they must still fit into the 255 bytes that most file systems allow for
// a name, which a suffix to the name of the object or its metadata does not.
const (
	objectTempPattern   = ".obj-*.tmp"
	objectBackupPattern = ".bak-*.tmp"
	metaTempPattern     = ".meta-*.tmp"
)

// existingPerm returns the permission bits of path if it exists as a regular
// file (with existed=true), or (0666, false) otherwise.
func existingPerm(fs afero.Fs, path string) (os.FileMode, bool) {
	if stat, err := fs.Stat(path); err == nil && !stat.IsDir() {
		return stat.Mode().Perm(), true
	}
	return 0666, false
}

// createTemp creates a file in dir and opens it for writing with mode. Its
// name is pattern with the "*" replaced by a random number, as os.CreateTemp
// makes it.
//
// afero.TempFile is of no use here. In the version of afero that this module
// requires, it appends the number to its argument instead of replacing a "*",
// and it creates the file with mode 0600, which would then be the mode of
// every object.
func createTemp(fs afero.Fs, dir, pattern string, perm os.FileMode) (f afero.File, name string, err error) {
	prefix, suffix, _ := strings.Cut(pattern, "*")

	for try := 0; ; try++ {
		name = filepath.Join(dir, prefix+strconv.FormatUint(uint64(rand.Uint32()), 10)+suffix)
		f, err = fs.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
		if os.IsExist(err) && try < 10000 {
			continue
		}
		return f, name, err
	}
}

// writeTemp writes input to a new file in dir with mode perm and returns the
// name of the file, which publish then moves to where it belongs. When
// preservePerm is true, Chmod applies perm explicitly so umask cannot narrow
// existing file permissions (such as 0664 -> 0644). The data is written to
// each of also as well, to hash it on the way. If writing fails, the file is
// removed.
func writeTemp(fs afero.Fs, dir, pattern string, perm os.FileMode, preservePerm bool, input io.Reader, also ...io.Writer) (name string, err error) {
	f, name, err := createTemp(fs, dir, pattern, perm)
	if err != nil {
		return "", err
	}
	if preservePerm {
		if err := fs.Chmod(name, perm); err != nil {
			f.Close()
			fs.Remove(name)
			return "", err
		}
	}

	w := io.Writer(f)
	if len(also) > 0 {
		w = io.MultiWriter(append([]io.Writer{f}, also...)...)
	}

	_, err = io.Copy(w, input)
	// The file is closed once, and before anything looks at it: some file
	// systems set the modification time on close, and afero's MemMapFs sets
	// it again if a file is closed twice.
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		fs.Remove(name)
		return "", err
	}
	return name, nil
}

// publish gives the file that writeTemp wrote its final name. It replaces the
// file that has the name as a whole: a reader that opened it before goes on
// reading what it opened, and there is no moment at which the name leads to a
// part of the new contents. If renaming fails, the temporary file is removed
// and the file that has the name stays as it is.
func publish(fs afero.Fs, tmpName, name string) error {
	if err := fs.Rename(tmpName, name); err != nil {
		fs.Remove(tmpName)
		return err
	}
	return nil
}

// unusedBackupName finds a fresh filename in dir matching objectBackupPattern
// that does not already exist, so backing up dstObj cannot collide with or
// delete an unrelated file.
func unusedBackupName(fs afero.Fs, dir string) (string, error) {
	prefix, suffix, _ := strings.Cut(objectBackupPattern, "*")
	for try := 0; try < 10000; try++ {
		cand := filepath.Join(dir, prefix+strconv.FormatUint(uint64(rand.Uint32()), 10)+suffix)
		if _, err := fs.Stat(cand); os.IsNotExist(err) {
			return cand, nil
		}
	}
	return "", fmt.Errorf("gofakes3: could not pick unused backup name in %q", dir)
}

// publishPair publishes a staged object file and its staged metadata file
// together. If publishing the metadata fails, the previous destination object
// (if any) is restored so failed writes never leave new bytes paired with old
// metadata.
func publishPair(objFs afero.Fs, tmpObj, dstObj string, metaFs afero.Fs, tmpMeta, dstMeta string) error {
	var backupObj string
	if stat, err := objFs.Stat(dstObj); err == nil && !stat.IsDir() {
		backupObj, err = unusedBackupName(objFs, filepath.Dir(dstObj))
		if err != nil {
			objFs.Remove(tmpObj)
			metaFs.Remove(tmpMeta)
			return err
		}
		if err := objFs.Rename(dstObj, backupObj); err != nil {
			objFs.Remove(tmpObj)
			metaFs.Remove(tmpMeta)
			return err
		}
	}

	restore := func() error {
		if backupObj == "" {
			if err := objFs.Remove(dstObj); err != nil && !os.IsNotExist(err) {
				return err
			}
			return nil
		}
		if err := objFs.Rename(backupObj, dstObj); err != nil {
			// Filesystems that disallow renaming over an existing target need
			// the failed replacement removed first.
			if rmErr := objFs.Remove(dstObj); rmErr != nil && !os.IsNotExist(rmErr) {
				return errors.Join(err, rmErr)
			}
			return objFs.Rename(backupObj, dstObj)
		}
		return nil
	}

	if err := objFs.Rename(tmpObj, dstObj); err != nil {
		objFs.Remove(tmpObj)
		metaFs.Remove(tmpMeta)
		if rerr := restore(); rerr != nil {
			return errors.Join(err, rerr)
		}
		return err
	}

	if err := metaFs.Rename(tmpMeta, dstMeta); err != nil {
		metaFs.Remove(tmpMeta)
		if rerr := restore(); rerr != nil {
			return errors.Join(err, rerr)
		}
		return err
	}

	if backupObj != "" {
		_ = objFs.Remove(backupObj)
	}
	return nil
}
