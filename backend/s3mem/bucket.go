package s3mem

import (
	"bytes"
	"io"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/internal/s3io"
	"github.com/ryszard/goskiplist/skiplist"
)

// nullVersionID is how a request names the version of an object that was
// written while versioning was not enabled for its bucket.
const nullVersionID gofakes3.VersionID = "null"

type versionGenFunc func() gofakes3.VersionID

type versioningStatus int

type bucket struct {
	name         string
	versioning   gofakes3.VersioningStatus
	versionGen   versionGenFunc
	creationDate gofakes3.ContentTime

	objects *skiplist.SkipList
}

func newBucket(name string, at time.Time, versionGen versionGenFunc) *bucket {
	return &bucket{
		name:         name,
		creationDate: gofakes3.NewContentTime(at),
		versionGen:   versionGen,
		objects:      skiplist.NewStringMap(),
	}
}

type bucketObject struct {
	name     string
	data     *bucketData
	versions *skiplist.SkipList
}

func (b *bucketObject) Iterator() *bucketObjectIterator {
	var iter skiplist.Iterator
	if b.versions != nil {
		iter = b.versions.Iterator()
	}

	return &bucketObjectIterator{
		data: b.data,
		iter: iter,
	}
}

type bucketObjectIterator struct {
	data     *bucketData
	iter     skiplist.Iterator
	cur      *bucketData
	seenData bool
	done     bool
}

func (b *bucketObjectIterator) Seek(key gofakes3.VersionID) bool {
	if b.iter != nil && b.iter.Seek(key) {
		return true
	}

	b.iter = nil
	if b.data != nil && b.data.versionID == key {
		b.data = nil
		b.done = true
		return true
	}

	b.data = nil
	b.done = true

	return false
}

func (b *bucketObjectIterator) Next() bool {
	if b.done {
		return false
	}

	if b.iter != nil {
		iterAlive := b.iter.Next()
		if iterAlive {
			b.cur = b.iter.Value().(*bucketData)
			return true
		}

		b.iter.Close()
		b.iter = nil
	}

	if b.data != nil {
		b.cur = b.data
		b.data = nil
		return true
	}

	b.done = true
	return false
}

func (b *bucketObjectIterator) Close() {
	if b.iter != nil {
		b.iter.Close()
	}
	b.done = true
}

func (b *bucketObjectIterator) Value() *bucketData {
	return b.cur
}

type bucketData struct {
	name         string
	lastModified time.Time
	versionID    gofakes3.VersionID
	deleteMarker bool
	body         []byte
	hash         []byte
	metadata     map[string]string

	// nullVersion is true if the item was written while versioning was not
	// enabled for the bucket. S3 calls that version "null"; versionID still
	// holds a generated ID, which keeps the keys of the version list unique.
	nullVersion bool
}

func (bi *bucketData) toObject(rangeRequest *gofakes3.ObjectRangeRequest, withBody bool) (obj *gofakes3.Object, err error) {
	sz := int64(len(bi.body))
	data := bi.body

	var contents io.ReadCloser
	var rnge *gofakes3.ObjectRange

	if withBody {
		// In case of a range request the correct part of the slice is extracted:
		rnge, err = rangeRequest.Range(sz)
		if err != nil {
			return nil, err
		}

		if rnge != nil {
			data = data[rnge.Start : rnge.Start+rnge.Length]
		}

		// The data slice should be completely replaced if the bucket item is edited, so
		// it should be safe to return the data slice directly.
		contents = s3io.ReaderWithDummyCloser{Reader: bytes.NewReader(data)}

	} else {
		contents = s3io.NoOpReadCloser{}
	}

	return &gofakes3.Object{
		Name:           bi.name,
		Hash:           bi.hash,
		Metadata:       bi.metadata,
		Size:           sz,
		Range:          rnge,
		IsDeleteMarker: bi.deleteMarker,
		VersionID:      bi.versionID,
		Contents:       contents,
	}, nil
}

func (b *bucket) setVersioning(enabled bool) {
	if enabled {
		b.versioning = gofakes3.VersioningEnabled
	} else if b.versioning == gofakes3.VersioningEnabled {
		b.versioning = gofakes3.VersioningSuspended
	}
}

func (b *bucket) object(objectName string) (obj *bucketObject) {
	objIface, _ := b.objects.Get(objectName)
	if objIface == nil {
		return nil
	}
	obj, _ = objIface.(*bucketObject)
	return obj
}

// objectVersion returns the version of an object that a request names: the
// current version if versionID is empty, the null version if it is "null",
// and the version with that ID otherwise. A delete marker is a version like
// any other here, except that it hides the object from a request without a
// version.
func (b *bucket) objectVersion(objectName string, versionID gofakes3.VersionID) (*bucketData, error) {
	obj := b.object(objectName)
	if obj == nil {
		return nil, gofakes3.KeyNotFound(objectName)
	}

	var ver *bucketData
	switch versionID {
	case "":
		if obj.data == nil || obj.data.deleteMarker {
			return nil, gofakes3.KeyNotFound(objectName)
		}
		return obj.data, nil
	case nullVersionID:
		ver = obj.nullVersion()
	default:
		ver = obj.version(versionID)
	}
	if ver == nil {
		return nil, gofakes3.ErrNoSuchVersion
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
func (b *bucketObject) nullVersion() *bucketData {
	if b.data != nil && b.data.nullVersion {
		return b.data
	}
	if b.versions == nil {
		return nil
	}

	iter := b.versions.Iterator()
	defer iter.Close()
	for iter.Next() {
		if ver := iter.Value().(*bucketData); ver.nullVersion {
			return ver
		}
	}
	return nil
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

// keep adds a version to the older versions of the object.
func (b *bucketObject) keep(ver *bucketData) {
	if b.versions == nil {
		b.versions = skiplist.NewCustomMap(func(l, r interface{}) bool {
			return l.(gofakes3.VersionID) < r.(gofakes3.VersionID)
		})
	}
	b.versions.Set(ver.versionID, ver)
}

// remove takes a version away from the object, whether it is the current
// version or an older one. It does not choose another current version.
func (b *bucketObject) remove(ver *bucketData) {
	if ver == nil {
		return
	}
	if b.data == ver {
		b.data = nil
	} else if b.versions != nil {
		b.versions.Delete(ver.versionID)
	}
}

// latest takes the most recent of the older versions out of them and returns
// it, or nil if there are none. Version IDs sort in the order in which they
// were generated.
func (b *bucketObject) latest() *bucketData {
	if b.versions == nil || b.versions.Len() == 0 {
		return nil
	}

	var ver *bucketData
	iter := b.versions.Iterator()
	for iter.Next() {
		ver = iter.Value().(*bucketData)
	}
	iter.Close()

	b.versions.Delete(ver.versionID)
	return ver
}

func (b *bucket) put(name string, item *bucketData) {
	// Always generate a version for convenience; we can just mask it on return.
	item.versionID = b.versionGen()
	item.nullVersion = b.versioning != gofakes3.VersioningEnabled

	object := b.object(name)
	if object == nil {
		object = &bucketObject{name: name}
		b.objects.Set(name, object)
	}

	if item.nullVersion {
		// An object has one null version at most. A write without versioning,
		// or with versioning suspended, replaces it wherever it is.
		object.remove(object.nullVersion())
	}
	if object.data != nil {
		// The current version has an ID, or the new one does: it stays, as an
		// older version.
		object.keep(object.data)
	}

	object.data = item
}

func (b *bucket) rm(name string, at time.Time) (result gofakes3.ObjectDeleteResult, rerr error) {
	object := b.object(name)
	if object == nil {
		// S3 does not report an error when attemping to delete a key that does not exist
		return result, nil
	}

	if b.versioning == gofakes3.VersioningNone {
		// The object is its null version and nothing else.
		b.objects.Delete(name)
		return result, nil
	}

	// A delete marker hides the object. With versioning enabled it gets an ID
	// of its own; with versioning suspended it is the null version, and put
	// has it replace the null version there was.
	item := &bucketData{lastModified: at, name: name, deleteMarker: true}
	b.put(name, item)
	result.IsDeleteMarker = true
	result.VersionID = b.resolvedVersionID(item)

	return result, nil
}

func (b *bucket) rmVersion(name string, versionID gofakes3.VersionID, at time.Time) (result gofakes3.ObjectDeleteResult, rerr error) {
	object := b.object(name)
	if object == nil {
		return result, nil
	}

	var ver *bucketData
	if versionID == nullVersionID {
		ver = object.nullVersion()
	} else {
		ver = object.version(versionID)
	}
	if ver == nil {
		// S3 does not report an error when attemping to delete a version that does not exist
		return result, nil
	}

	result.VersionID = versionID
	result.IsDeleteMarker = ver.deleteMarker
	object.remove(ver)

	if object.data == nil {
		// Without its current version, the most recent of the others is the
		// current one again.
		object.data = object.latest()
	}
	if object.data == nil {
		b.objects.Delete(name)
	}

	return result, nil
}
