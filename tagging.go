package gofakes3

import (
	"bytes"
	"encoding/xml"
	"io"
	"net/http"
	"net/textproto"
	"net/url"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/johannesboyne/gofakes3/internal/s3tag"
)

// taggingMetaKey is the metadata key that holds the tags of an object. It is
// the header PutObject takes them from, and the value keeps its URL-encoded
// form ("k1=v1&k2=v2").
const taggingMetaKey = s3tag.MetaKey

// nullVersionID names the null version of an object: the one written while
// its bucket was not versioned.
const nullVersionID VersionID = "null"

// Limits on object tags, as enforced by S3. The lengths are in UTF-16 code
// units.
const (
	maxObjectTags  = 10
	maxTagKeyLen   = 128
	maxTagValueLen = 256
)

// tagPunctuation holds the characters S3 allows in a tag key or value besides
// letters, numbers and spaces.
const tagPunctuation = "+-=._:/@"

// TaggingBackend reads and updates an object's tags in place without
// rewriting its body. Backends that do not implement TaggingBackend fall
// back to HeadObject/GetObject and PutObject.
//
// versionID is empty when the request omitted versionId, "null" for an
// explicit null version, or a specific version ID.
// tags is the URL-encoded tag string (empty when clearing tags).
// Both methods return the resolved version ID (empty when the bucket has
// never had versioning enabled, "null" for a null version in a versioned
// or suspended bucket, or the version's ID).
//
// The tags are the X-Amz-Tagging entry of the object's metadata, where
// PutObject receives them. HeadObject and GetObject must keep returning them
// there: the tag count of a response and the tags of a copy come from it.
type TaggingBackend interface {
	GetObjectTagging(bucket, object string, versionID VersionID) (tags string, resolvedVersionID VersionID, err error)
	SetObjectTagging(bucket, object string, versionID VersionID, tags string) (resolvedVersionID VersionID, err error)
}

// routeBucketTagging handles '?tagging' on a bucket. Bucket tags are not
// stored: GET answers as S3 does for a bucket without tags, DELETE has nothing
// to remove and PUT is refused rather than dropped.
func (g *GoFakeS3) routeBucketTagging(bucket string, w http.ResponseWriter, r *http.Request) error {
	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	switch r.Method {
	case "GET":
		return ResourceError(ErrNoSuchTagSet, bucket)
	case "PUT":
		return ErrNotImplemented
	case "DELETE":
		w.WriteHeader(http.StatusNoContent)
		return nil
	default:
		return ErrMethodNotAllowed
	}
}

func (g *GoFakeS3) getObjectTagging(bucket, object string, versionID VersionID, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "GET OBJECT TAGGING", bucket, object, versionID)

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	var value string
	var version VersionID
	var err error
	if tb, ok := g.storage.(TaggingBackend); ok {
		value, version, err = tb.GetObjectTagging(bucket, object, versionID)
	} else {
		value, version, err = g.readObjectTags(bucket, object, versionID)
	}
	if err != nil {
		return err
	}

	// Tags stored before they were validated may not parse; return the rest.
	tags, _ := decodeTags(value)

	if version != "" {
		w.Header().Set("x-amz-version-id", string(version))
	}
	return g.xmlEncoder(w).Encode(Tagging{
		Xmlns:  "http://s3.amazonaws.com/doc/2006-03-01/",
		TagSet: TagSet{Tags: tags},
	})
}

func (g *GoFakeS3) putObjectTagging(bucket, object string, versionID VersionID, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "PUT OBJECT TAGGING", bucket, object, versionID)
	defer r.Body.Close()

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	tags, err := g.readTaggingBody(r)
	if err != nil {
		return err
	}
	if err := validateTags(tags); err != nil {
		return err
	}

	return g.setObjectTags(bucket, object, versionID, encodeTags(tags), http.StatusOK, w)
}

func (g *GoFakeS3) deleteObjectTagging(bucket, object string, versionID VersionID, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "DELETE OBJECT TAGGING", bucket, object, versionID)

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	return g.setObjectTags(bucket, object, versionID, "", http.StatusNoContent, w)
}

// taggingRequest is the body of PutObjectTagging. The elements S3 requires are
// pointers, which tells a missing element from an empty one.
type taggingRequest struct {
	XMLName xml.Name `xml:"Tagging"`
	TagSet  *struct {
		Tags []struct {
			Key   *string `xml:"Key"`
			Value *string `xml:"Value"`
		} `xml:"Tag"`
	} `xml:"TagSet"`
}

// readTaggingBody reads the tag set of a PutObjectTagging request. Like
// PutObject, it checks the body against Content-MD5 if the header is there. A
// Tagging without a TagSet, or a Tag without a Key or a Value, is malformed;
// an empty TagSet is how a client removes all tags.
func (g *GoFakeS3) readTaggingBody(r *http.Request) ([]Tag, error) {
	var md5Base64 string
	if g.integrityCheck {
		md5Base64 = r.Header.Get("Content-MD5")

		if _, ok := r.Header[textproto.CanonicalMIMEHeaderKey("Content-MD5")]; ok && md5Base64 == "" {
			return nil, ErrInvalidDigest
		}
	}

	rdr, err := newHashingReader(r.Body, md5Base64)
	if err != nil {
		return nil, err
	}
	// The digest is compared when the body ends, so the error of a mismatch
	// comes out of this read.
	body, err := io.ReadAll(rdr)
	if err != nil {
		return nil, err
	}

	var in taggingRequest
	if err := xml.Unmarshal(body, &in); err != nil {
		return nil, ErrorMessage(ErrMalformedXML, err.Error())
	}
	if in.TagSet == nil {
		return nil, ErrorMessage(ErrMalformedXML, ErrMalformedXML.Message())
	}

	tags := make([]Tag, 0, len(in.TagSet.Tags))
	for _, tag := range in.TagSet.Tags {
		if tag.Key == nil || tag.Value == nil {
			return nil, ErrorMessage(ErrMalformedXML, ErrMalformedXML.Message())
		}
		tags = append(tags, Tag{Key: *tag.Key, Value: *tag.Value})
	}
	return tags, nil
}

// tagWriteAttempts is how often storeObjectTags reads and writes an object
// again when it was replaced in the meantime.
const tagWriteAttempts = 5

// setObjectTags replaces the tags of an object with tags, as encoded by
// encodeTags, and writes the response.
func (g *GoFakeS3) setObjectTags(bucket, object string, versionID VersionID, tags string, status int, w http.ResponseWriter) error {
	version, err := g.storeObjectTags(bucket, object, versionID, tags)
	if err != nil {
		return err
	}

	if version != "" {
		w.Header().Set("x-amz-version-id", string(version))
	}
	w.WriteHeader(status)
	return nil
}

// storeObjectTags replaces the tags of an object and returns the version they
// were stored with. A TaggingBackend does this in place. For any other backend
// the object is written again, which is tried a few times if the object keeps
// changing in between.
func (g *GoFakeS3) storeObjectTags(bucket, object string, versionID VersionID, tags string) (VersionID, error) {
	if tb, ok := g.storage.(TaggingBackend); ok {
		return tb.SetObjectTagging(bucket, object, versionID, tags)
	}

	versionID, err := g.fallbackVersion(bucket, versionID)
	if err != nil {
		return "", err
	}

	for attempt := 1; ; attempt++ {
		version, err := g.writeObjectTags(bucket, object, versionID, tags)
		if HasErrorCode(err, ErrPreconditionFailed) {
			if attempt < tagWriteAttempts {
				continue
			}
			return "", ErrorMessage(ErrOperationAborted, ErrOperationAborted.Message())
		}
		return version, err
	}
}

// fallbackVersion maps the version of a tagging request to one that Backend
// and VersionedBackend can address. They cannot name the null version: it is
// the current version in a bucket that was never versioned, and is not found
// in any other bucket.
func (g *GoFakeS3) fallbackVersion(bucket string, versionID VersionID) (VersionID, error) {
	if versionID != nullVersionID {
		return versionID, nil
	}
	if g.versioned != nil {
		config, err := g.versioned.VersioningConfiguration(bucket)
		if err != nil {
			return "", err
		}
		if config.Status != VersioningNone {
			return "", ErrNoSuchVersion
		}
	}
	return "", nil
}

// readObjectTags returns the tags of an object, and the version they belong
// to, from a backend that is not a TaggingBackend.
func (g *GoFakeS3) readObjectTags(bucket, object string, versionID VersionID) (string, VersionID, error) {
	versionID, err := g.fallbackVersion(bucket, versionID)
	if err != nil {
		return "", "", err
	}

	var obj *Object
	if versionID == "" {
		obj, err = g.storage.GetObject(bucket, object, nil)
	} else if g.versioned == nil {
		return "", "", ErrNotImplemented
	} else {
		obj, err = g.versioned.HeadObjectVersion(bucket, object, versionID)
	}
	if err != nil {
		return "", "", err
	}
	if obj == nil {
		return "", "", ErrInternal
	}
	obj.Contents.Close()
	if obj.IsDeleteMarker {
		if versionID != "" {
			return "", "", ErrMethodNotAllowed
		}
		return "", "", KeyNotFound(object)
	}

	return taggingValue(obj.Metadata), obj.VersionID, nil
}

// writeObjectTags stores tags with the current version of an object in a
// backend that is not a TaggingBackend. The Backend interface cannot change
// the metadata of an object on its own, so the object is written again with
// its contents and the new metadata; in a versioned bucket, this creates a new
// version. The write is conditional on the ETag that was read and fails with
// ErrPreconditionFailed if the object was replaced in the meantime.
func (g *GoFakeS3) writeObjectTags(bucket, object string, versionID VersionID, tags string) (VersionID, error) {
	obj, err := g.storage.GetObject(bucket, object, nil)
	if err != nil {
		return "", err
	}
	if obj == nil {
		return "", ErrInternal
	}

	if obj.IsDeleteMarker {
		obj.Contents.Close()
		return "", KeyNotFound(object)
	}

	if versionID != "" && versionID != obj.VersionID {
		// Writing an older version again would make it the current one.
		obj.Contents.Close()
		return "", ErrNotImplemented
	}

	if taggingValue(obj.Metadata) == tags {
		obj.Contents.Close()
		return obj.VersionID, nil
	}

	// Read the whole body first: a backend may truncate the stored object
	// before it reads the new contents.
	body, err := ReadAll(obj.Contents, obj.Size)
	obj.Contents.Close()
	if err != nil {
		return "", err
	}

	// An empty value rather than no key, so that a backend which still merges
	// the previous metadata into a PUT does not bring the old tags back.
	meta := s3tag.Set(obj.Metadata, tags)

	etag := FormatETag(obj.Hash)
	result, err := g.storage.PutObject(bucket, object, meta, bytes.NewReader(body), int64(len(body)), &PutConditions{IfMatch: &etag})
	if err != nil {
		return "", err
	}
	return result.VersionID, nil
}

// taggingValue returns the tags in the metadata of an object, in their
// URL-encoded form. A backend may not keep the case of metadata keys, so any
// spelling of X-Amz-Tagging is taken.
func taggingValue(meta map[string]string) string {
	return s3tag.Get(meta)
}

// validateTaggingHeader checks the tags sent with PutObject, CopyObject or
// CreateMultipartUpload in the x-amz-tagging header, if there is one.
func validateTaggingHeader(meta map[string]string) error {
	value, ok := meta[taggingMetaKey]
	if !ok {
		return nil
	}
	tags, err := decodeTags(value)
	if err != nil {
		return err
	}
	return validateTags(tags)
}

// validateTags checks a tag set against the S3 limits.
func validateTags(tags []Tag) error {
	if len(tags) > maxObjectTags {
		return ErrorMessage(ErrInvalidTag, "Object tags cannot be greater than 10")
	}

	seen := make(map[string]bool, len(tags))
	for _, tag := range tags {
		switch {
		case !validTagText(tag.Key, 1, maxTagKeyLen):
			return ErrorMessagef(ErrInvalidTag, "The TagKey you have provided is invalid: %q", tag.Key)
		case !validTagText(tag.Value, 0, maxTagValueLen):
			return ErrorMessagef(ErrInvalidTag, "The TagValue you have provided is invalid for key %q", tag.Key)
		case strings.HasPrefix(strings.ToLower(tag.Key), "aws:"):
			return ErrorMessage(ErrInvalidTag, "Your TagKey cannot be prefixed with aws:")
		case seen[tag.Key]:
			return ErrorMessagef(ErrInvalidTag, "Cannot provide multiple Tags with the same key %q", tag.Key)
		}
		seen[tag.Key] = true
	}
	return nil
}

// validTagText reports whether s may be a tag key or value: it is made of
// letters, numbers, spaces and the characters in tagPunctuation, and takes
// between min and max UTF-16 code units, which is how S3 measures it. A
// character outside the Basic Multilingual Plane takes two.
func validTagText(s string, min, max int) bool {
	if !utf8.ValidString(s) {
		return false
	}

	units := 0
	for _, r := range s {
		if !unicode.IsLetter(r) && !unicode.IsNumber(r) && !unicode.Is(unicode.Z, r) && !strings.ContainsRune(tagPunctuation, r) {
			return false
		}
		units++
		if r > 0xFFFF {
			units++
		}
	}
	return units >= min && units <= max
}

// encodeTags returns tags in the URL-encoded form of the x-amz-tagging header.
func encodeTags(tags []Tag) string {
	values := make(url.Values, len(tags))
	for _, tag := range tags {
		values.Add(tag.Key, tag.Value)
	}
	return values.Encode()
}

// decodeTags parses tags in the form of the x-amz-tagging header, sorted by
// key. On a malformed value, it returns the tags that did parse and an
// InvalidTag error.
func decodeTags(value string) ([]Tag, error) {
	values, err := url.ParseQuery(value)
	if err != nil {
		err = ErrorMessage(ErrInvalidTag, "The x-amz-tagging header is not URL-encoded")
	}

	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var tags []Tag
	for _, key := range keys {
		for _, v := range values[key] {
			tags = append(tags, Tag{Key: key, Value: v})
		}
	}
	return tags, err
}
