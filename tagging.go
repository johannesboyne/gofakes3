package gofakes3

import (
	"bytes"
	"encoding/base64"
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
// rewriting its body. For a Backend that does not implement TaggingBackend,
// GetObjectTagging reads the tags with HeadObject or HeadObjectVersion, and
// PutObjectTagging and DeleteObjectTagging are not implemented: the Backend
// interface can only change tags by writing the whole object again, which
// cannot be told apart from a PUT that arrives in the meantime.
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
	versionID, err := g.taggingVersionID(versionID)
	if err != nil {
		return err
	}

	var value string
	var version VersionID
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

	g.writeTaggingVersion(w, version)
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

// readTaggingBody reads the tag set of a PutObjectTagging request. Like
// PutObject, it checks the body against Content-MD5 if the header is there,
// and against the checksums that the request declares (in headers or aws-chunked
// trailers).
func (g *GoFakeS3) readTaggingBody(r *http.Request) ([]Tag, error) {
	var md5Base64 string
	if g.integrityCheck {
		md5Base64 = r.Header.Get("Content-MD5")

		if _, ok := r.Header[textproto.CanonicalMIMEHeaderKey("Content-MD5")]; ok && md5Base64 == "" {
			return nil, ErrInvalidDigest
		}
	}

	var reader io.Reader = r.Body
	var trailer string
	if isStreamingPayload(r.Header.Get("X-Amz-Content-Sha256")) {
		trailer = r.Header.Get("X-Amz-Trailer")
		cr := newChunkedReader(r.Body)
		if g.integrityCheck && trailer != "" {
			cr.verifyTrailer(trailer)
		}
		reader = cr
	}

	rdr, err := newHashingReader(reader, md5Base64)
	if err != nil {
		return nil, err
	}
	// The digest (and any chunked checksum trailer) is compared when the body
	// ends, so the error of a mismatch comes out of this read.
	body, err := io.ReadAll(rdr)
	if err != nil {
		return nil, err
	}

	if g.integrityCheck {
		if err := verifyChecksumHeaders(r.Header, trailer, body); err != nil {
			return nil, err
		}
	}

	return parseTaggingXML(body)
}

// verifyChecksumHeaders checks a request body against the x-amz-checksum-*
// headers of the request. A checksum that x-amz-sdk-checksum-algorithm
// announces has to be present in the headers or declared as a chunked trailer.
func verifyChecksumHeaders(h http.Header, trailer string, body []byte) error {
	trailerHas := func(name string) bool {
		for _, part := range strings.Split(trailer, ",") {
			if strings.EqualFold(strings.TrimSpace(part), name) {
				return true
			}
		}
		return false
	}

	if algorithm := h.Get("X-Amz-Sdk-Checksum-Algorithm"); algorithm != "" {
		name := "x-amz-checksum-" + strings.ToLower(algorithm)
		if newChecksumHash(name) == nil {
			return ErrorInvalidArgument("x-amz-sdk-checksum-algorithm", algorithm, "Unknown checksum algorithm")
		}
		if h.Get(name) == "" && !trailerHas(name) {
			return ErrorMessagef(ErrInvalidDigest, "The request declares the checksum algorithm %s but has no %s header", algorithm, name)
		}
	}

	for _, name := range checksumHeaders {
		values, ok := h[textproto.CanonicalMIMEHeaderKey(name)]
		if !ok {
			continue
		}

		hash := newChecksumHash(name)
		var want []byte
		var decodeErr error
		if len(values) == 1 {
			want, decodeErr = base64.StdEncoding.DecodeString(values[0])
		} else {
			decodeErr = ErrInvalidDigest
		}
		if decodeErr != nil || len(want) != hash.Size() {
			return ErrorMessagef(ErrInvalidDigest, "The value of the %s header is not valid", name)
		}

		hash.Write(body)
		if !bytes.Equal(hash.Sum(nil), want) {
			return ErrorMessagef(ErrBadDigest, "The %s you specified did not match what we received", name)
		}
	}
	return nil
}

// parseTaggingXML reads a Tagging document, the body of PutObjectTagging. A
// Tagging without a TagSet, an unknown child element, or a Tag without both
// Key and Value is malformed; an empty TagSet is how a client removes all tags.
// Nothing may come after the document but white space and comments, and nothing
// but that, the XML declaration and a document type before it.
func parseTaggingXML(body []byte) ([]Tag, error) {
	malformed := func(err error) error {
		if err == nil || err == io.EOF {
			return ErrorMessage(ErrMalformedXML, ErrMalformedXML.Message())
		}
		return ErrorMessage(ErrMalformedXML, err.Error())
	}

	dec := xml.NewDecoder(bytes.NewReader(body))

	var root *xml.StartElement
	for root == nil {
		tok, err := dec.Token()
		if err != nil {
			return nil, malformed(err)
		}
		switch tok := tok.(type) {
		case xml.StartElement:
			root = &tok
		case xml.CharData:
			if len(bytes.TrimSpace(tok)) != 0 {
				return nil, malformed(nil)
			}
		case xml.ProcInst, xml.Comment, xml.Directive:
		default:
			return nil, malformed(nil)
		}
	}

	if root.Name.Local != "Tagging" {
		return nil, malformed(nil)
	}

	tags, err := decodeTaggingElement(dec)
	if err != nil {
		return nil, malformed(err)
	}

	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		} else if err != nil {
			return nil, malformed(err)
		}
		switch tok := tok.(type) {
		case xml.CharData:
			if len(bytes.TrimSpace(tok)) != 0 {
				return nil, malformed(nil)
			}
		case xml.Comment:
		default:
			return nil, malformed(nil)
		}
	}

	return tags, nil
}

func decodeTaggingElement(dec *xml.Decoder) ([]Tag, error) {
	var tags []Tag
	sawTagSet := false
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch tok := tok.(type) {
		case xml.EndElement:
			if !sawTagSet {
				return nil, ErrMalformedXML
			}
			return tags, nil
		case xml.StartElement:
			if tok.Name.Local != "TagSet" || sawTagSet {
				return nil, ErrMalformedXML
			}
			sawTagSet = true
			tags, err = decodeTagSetElement(dec)
			if err != nil {
				return nil, err
			}
		case xml.CharData:
			if len(bytes.TrimSpace(tok)) != 0 {
				return nil, ErrMalformedXML
			}
		case xml.Comment:
		default:
			return nil, ErrMalformedXML
		}
	}
}

func decodeTagSetElement(dec *xml.Decoder) ([]Tag, error) {
	tags := []Tag{}
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		switch tok := tok.(type) {
		case xml.EndElement:
			return tags, nil
		case xml.StartElement:
			if tok.Name.Local != "Tag" {
				return nil, ErrMalformedXML
			}
			tag, err := decodeTagElement(dec)
			if err != nil {
				return nil, err
			}
			tags = append(tags, tag)
		case xml.CharData:
			if len(bytes.TrimSpace(tok)) != 0 {
				return nil, ErrMalformedXML
			}
		case xml.Comment:
		default:
			return nil, ErrMalformedXML
		}
	}
}

func decodeTagElement(dec *xml.Decoder) (Tag, error) {
	var key, value *string
	for {
		tok, err := dec.Token()
		if err != nil {
			return Tag{}, err
		}
		switch tok := tok.(type) {
		case xml.EndElement:
			if key == nil || value == nil {
				return Tag{}, ErrMalformedXML
			}
			return Tag{Key: *key, Value: *value}, nil
		case xml.StartElement:
			switch tok.Name.Local {
			case "Key":
				if key != nil {
					return Tag{}, ErrMalformedXML
				}
				s, err := decodeTextOnlyElement(dec)
				if err != nil {
					return Tag{}, err
				}
				key = &s
			case "Value":
				if value != nil {
					return Tag{}, ErrMalformedXML
				}
				s, err := decodeTextOnlyElement(dec)
				if err != nil {
					return Tag{}, err
				}
				value = &s
			default:
				return Tag{}, ErrMalformedXML
			}
		case xml.CharData:
			if len(bytes.TrimSpace(tok)) != 0 {
				return Tag{}, ErrMalformedXML
			}
		case xml.Comment:
		default:
			return Tag{}, ErrMalformedXML
		}
	}
}

func decodeTextOnlyElement(dec *xml.Decoder) (string, error) {
	var b strings.Builder
	for {
		tok, err := dec.Token()
		if err != nil {
			return "", err
		}
		switch tok := tok.(type) {
		case xml.EndElement:
			return b.String(), nil
		case xml.CharData:
			b.Write(tok)
		case xml.Comment:
		default:
			return "", ErrMalformedXML
		}
	}
}

// setObjectTags replaces the tags of an object with tags, as encoded by
// encodeTags, and writes the response.
func (g *GoFakeS3) setObjectTags(bucket, object string, versionID VersionID, tags string, status int, w http.ResponseWriter) error {
	tb, ok := g.storage.(TaggingBackend)
	if !ok {
		// Backend can only store tags by writing the object again with its
		// contents and all of its metadata. A PUT in between is lost that
		// way, and an ETag does not show one that has the same contents; in a
		// bucket with versioning, the write also adds a version.
		return ErrorMessage(ErrNotImplemented, "The storage backend cannot change the tags of an object in place")
	}

	versionID, err := g.taggingVersionID(versionID)
	if err != nil {
		return err
	}

	version, err := tb.SetObjectTagging(bucket, object, versionID, tags)
	if err != nil {
		return err
	}

	g.writeTaggingVersion(w, version)
	w.WriteHeader(status)
	return nil
}

// taggingVersionID maps the version of a tagging request to the one to ask
// the backend for. If versions are not in use, because the backend has none
// or WithoutVersioning disabled them, an object is its own null version and
// has no other.
func (g *GoFakeS3) taggingVersionID(versionID VersionID) (VersionID, error) {
	if g.versioned != nil || versionID == "" {
		return versionID, nil
	}
	if versionID == nullVersionID {
		return "", nil
	}
	return "", ErrNotImplemented
}

// writeTaggingVersion sets the header that names the version a tagging request
// was applied to, unless versions are not in use.
func (g *GoFakeS3) writeTaggingVersion(w http.ResponseWriter, version VersionID) {
	if g.versioned != nil && version != "" {
		w.Header().Set("x-amz-version-id", string(version))
	}
}

// readObjectTags returns the tags of an object, and the version they belong
// to, from a backend that is not a TaggingBackend. versionID has been through
// taggingVersionID, so a version is only asked of a VersionedBackend.
func (g *GoFakeS3) readObjectTags(bucket, object string, versionID VersionID) (string, VersionID, error) {
	var obj *Object
	var err error
	if versionID == "" {
		obj, err = g.storage.HeadObject(bucket, object)
	} else {
		obj, err = g.versioned.HeadObjectVersion(bucket, object, versionID)
	}
	if err != nil {
		return "", "", err
	}
	if obj == nil {
		return "", "", ErrInternal
	}
	if obj.Contents != nil {
		obj.Contents.Close()
	}
	if obj.IsDeleteMarker {
		if versionID != "" {
			return "", "", ErrMethodNotAllowed
		}
		return "", "", KeyNotFound(object)
	}

	return taggingValue(obj.Metadata), obj.VersionID, nil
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
