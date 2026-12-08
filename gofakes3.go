package gofakes3

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/textproto"
	"net/url"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// GoFakeS3 implements HTTP handlers for processing S3 requests and returning
// S3 responses.
//
// Logic is delegated to other components, like Backend or uploader.
type GoFakeS3 struct {
	requestID uint64

	storage   Backend
	versioned VersionedBackend

	wrapCORS                func(h http.Handler) http.Handler // WithInsecureCORS
	timeSource              TimeSource                        // WithTimeSource
	timeSkew                time.Duration                     // WithTimeSkewLimit
	metadataSizeLimit       int                               // WithMetadataSizeLimit
	integrityCheck          bool                              // WithIntegrityCheck
	failOnUnimplementedPage bool                              // WithUnimplementedPageError
	hostBucket              bool                              // WithHostBucket
	hostBucketBases         []string                          // WithHostBucketBase
	autoBucket              bool                              // WithAutoBucket
	uploader                MultipartBackend
	log                     Logger
}

// New creates a new GoFakeS3 using the supplied Backend. Backends are pluggable.
// Several Backend implementations ship with GoFakeS3, which can be found in the
// gofakes3/backends package.
func New(backend Backend, options ...Option) *GoFakeS3 {
	s3 := &GoFakeS3{
		storage:           backend,
		timeSkew:          DefaultSkewLimit,
		metadataSizeLimit: DefaultMetadataSizeLimit,
		integrityCheck:    true,
		requestID:         0,
		wrapCORS:          wrapCORS,
	}

	// versioned MUST be set before options as one of the options disables it:
	s3.versioned, _ = backend.(VersionedBackend)

	for _, opt := range options {
		opt(s3)
	}
	if s3.log == nil {
		s3.log = DiscardLog()
	}
	if s3.timeSource == nil {
		s3.timeSource = DefaultTimeSource()
	}
	if mpb, ok := backend.(MultipartBackend); ok {
		s3.uploader = mpb
	} else {
		s3.uploader = newUploader(backend, s3.timeSource)
	}

	return s3
}

func (g *GoFakeS3) nextRequestID() uint64 {
	return atomic.AddUint64(&g.requestID, 1)
}

// Create the AWS S3 API
func (g *GoFakeS3) Server() http.Handler {
	var handler http.Handler = g.wrapCORS(http.HandlerFunc(g.routeBase))

	if g.timeSkew != 0 {
		handler = g.timeSkewMiddleware(handler)
	}

	if len(g.hostBucketBases) > 0 {
		handler = g.hostBucketBaseMiddleware(handler)
	} else if g.hostBucket {
		handler = g.hostBucketMiddleware(handler)
	}

	return handler
}

func (g *GoFakeS3) timeSkewMiddleware(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, rq *http.Request) {
		timeHdr := rq.Header.Get("x-amz-date")

		if timeHdr != "" {
			rqTime, _ := time.Parse("20060102T150405Z", timeHdr)
			at := g.timeSource.Now()
			skew := at.Sub(rqTime)

			if skew < -g.timeSkew || skew > g.timeSkew {
				g.httpError(w, rq, requestTimeTooSkewed(at, g.timeSkew))
				return
			}
		}

		handler.ServeHTTP(w, rq)
	})
}

// hostBucketMiddleware forces the server to use VirtualHost-style bucket URLs:
// https://docs.aws.amazon.com/AmazonS3/latest/dev/UsingBucket.html
func (g *GoFakeS3) hostBucketMiddleware(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, rq *http.Request) {
		parts := strings.SplitN(rq.Host, ".", 2)
		bucket := parts[0]

		p := rq.URL.Path
		rq.URL.Path = "/" + bucket
		if p != "/" {
			rq.URL.Path += p
		}
		g.log.Print(LogInfo, p, "=>", rq.URL)

		handler.ServeHTTP(w, rq)
	})
}

// hostBucketBaseMiddleware forces the server to use VirtualHost-style bucket URLs:
// https://docs.aws.amazon.com/AmazonS3/latest/dev/UsingBucket.html
func (g *GoFakeS3) hostBucketBaseMiddleware(handler http.Handler) http.Handler {
	bases := make([]string, len(g.hostBucketBases))
	for idx, base := range g.hostBucketBases {
		bases[idx] = "." + strings.Trim(base, ".")
	}

	matchBucket := func(host string) (bucket string, ok bool) {
		for _, base := range bases {
			if !strings.HasSuffix(host, base) {
				continue
			}
			bucket = host[:len(host)-len(base)]
			if idx := strings.IndexByte(bucket, '.'); idx >= 0 {
				continue
			}
			return bucket, true
		}
		return "", false
	}

	return http.HandlerFunc(func(w http.ResponseWriter, rq *http.Request) {
		bucket, ok := matchBucket(rq.Host)
		if !ok {
			handler.ServeHTTP(w, rq)
			return
		}
		p := rq.URL.Path
		rq.URL.Path = "/" + bucket
		if p != "/" {
			rq.URL.Path += p
		}
		g.log.Print(LogInfo, p, "=>", rq.URL)

		handler.ServeHTTP(w, rq)
	})
}

func (g *GoFakeS3) httpError(w http.ResponseWriter, r *http.Request, err error) {
	resp := ensureErrorResponse(err, "") // FIXME: request id
	if resp.ErrorCode() == ErrInternal {
		g.log.Print(LogErr, err)
	}

	w.WriteHeader(resp.ErrorCode().Status())

	if r.Method != http.MethodHead {
		if err := g.xmlEncoder(w).Encode(resp); err != nil {
			g.log.Print(LogErr, err)
			return
		}
	}
}

func (g *GoFakeS3) listBuckets(w http.ResponseWriter, r *http.Request) error {
	buckets, err := g.storage.ListBuckets()
	if err != nil {
		return err
	}

	s := &Storage{
		Xmlns:   "http://s3.amazonaws.com/doc/2006-03-01/",
		Buckets: buckets,
		Owner: &UserInfo{
			ID:          "fe7272ea58be830e56fe1663b10fafef",
			DisplayName: "GoFakeS3",
		},
	}

	return g.xmlEncoder(w).Encode(s)
}

// S3 has two versions of this API, both of which are close to identical. We manage that
// jank in here so the Backend doesn't have to with the following tricks:
//
// - Hiding the NextMarker inside the ContinuationToken for V2 calls
// - Masking the Owner in the response for V2 calls
//
// The wrapping response objects are slightly different too, but the list of
// objects is pretty much the same.
//
// - https://docs.aws.amazon.com/AmazonS3/latest/API/RESTBucketGET.html
// - https://docs.aws.amazon.com/AmazonS3/latest/API/v2-RESTBucketGET.html
func (g *GoFakeS3) listBucket(bucketName string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "LIST BUCKET")

	if err := g.ensureBucketExists(bucketName); err != nil {
		return err
	}

	q := r.URL.Query()
	prefix := prefixFromQuery(q)
	page, err := listBucketPageFromQuery(q)
	if err != nil {
		return err
	}

	isVersion2 := q.Get("list-type") == "2"

	g.log.Print(LogInfo, "bucketName:", bucketName, "prefix:", prefix, "page:", fmt.Sprintf("%+v", page))

	// S3 answers max-keys=0 with no keys and IsTruncated false. A backend reads
	// a MaxKeys of 0 as no limit, so it is not asked.
	objects := NewObjectList()
	if page.MaxKeys > 0 {
		objects, err = g.storage.ListBucket(bucketName, &prefix, page)
	}
	if err != nil {
		if err == ErrInternalPageNotImplemented && !g.failOnUnimplementedPage {
			// We have observed (though not yet confirmed) that simple clients
			// tend to work fine if you simply ignore pagination, so the
			// default if this is not implemented is to retry without it. If
			// you care about this performance impact for some weird reason,
			// you'll need to handle it yourself.
			objects, err = g.storage.ListBucket(bucketName, &prefix, ListBucketPage{})
			if err != nil {
				return err
			}

		} else if err == ErrInternalPageNotImplemented && g.failOnUnimplementedPage {
			return ErrNotImplemented
		} else {
			return err
		}
	}

	base := ListBucketResultBase{
		Xmlns:          "http://s3.amazonaws.com/doc/2006-03-01/",
		Name:           bucketName,
		CommonPrefixes: objects.CommonPrefixes,
		Contents:       objects.Contents,
		IsTruncated:    objects.IsTruncated,
		Delimiter:      prefix.Delimiter,
		Prefix:         prefix.Prefix,
		MaxKeys:        page.MaxKeys,
	}

	if !isVersion2 {
		var result = &ListBucketResult{
			ListBucketResultBase: base,
			Marker:               page.Marker,
		}
		if base.Delimiter != "" {
			// From the S3 docs: "This element is returned only if you specify
			// a delimiter request parameter." Dunno why. This hack has been moved
			// into GoFakeS3 to spare backend implementers the trouble.
			result.NextMarker = objects.NextMarker
		}
		return g.xmlEncoder(w).Encode(result)

	} else {
		var result = &ListBucketResultV2{
			ListBucketResultBase: base,
			KeyCount:             int64(len(objects.CommonPrefixes) + len(objects.Contents)),
			StartAfter:           q.Get("start-after"),
			ContinuationToken:    q.Get("continuation-token"),
		}
		if objects.NextMarker != "" {
			// We are just cheating with these continuation tokens; they're just the NextMarker
			// from v1 in disguise! That may change at any time and should not be relied upon
			// though.
			result.NextContinuationToken = base64.URLEncoding.EncodeToString([]byte(objects.NextMarker))
		}

		// On the topic of "fetch-owner", the AWS docs say, in typically vague style:
		// "If you want the owner information in the response, you can specify
		// this parameter with the value set to true."
		//
		// What does the bare word 'true' mean when we're talking about a query
		// string parameter, which can only be a string? Does it mean the word
		// 'true'? Does it mean 'any truthy string'? Does it mean only the key
		// needs to be present (i.e. '?fetch-owner'), which we are assuming
		// for now? This is why you need proper technical writers.
		//
		// Probably need to hit up the s3assumer at some point, but until then, here's
		// another FIXME!
		if _, ok := q["fetch-owner"]; !ok {
			for _, v := range result.Contents {
				v.Owner = nil
			}
		}

		return g.xmlEncoder(w).Encode(result)
	}
}

func (g *GoFakeS3) getBucketLocation(bucketName string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "GET BUCKET LOCATION")

	if err := g.ensureBucketExists(bucketName); err != nil { // S300006
		return err
	}

	result := GetBucketLocation{
		Xmlns:              "http://s3.amazonaws.com/doc/2006-03-01/",
		LocationConstraint: "",
	}

	return g.xmlEncoder(w).Encode(result)
}

func (g *GoFakeS3) listBucketVersions(bucketName string, w http.ResponseWriter, r *http.Request) error {
	if g.versioned == nil {
		return ErrNotImplemented
	}

	if err := g.ensureBucketExists(bucketName); err != nil {
		return err
	}

	q := r.URL.Query()
	prefix := prefixFromQuery(q)
	page, err := listBucketVersionsPageFromQuery(q)
	if err != nil {
		return err
	}

	// S300004:
	if page.HasVersionIDMarker {
		if page.VersionIDMarker == "" {
			return ErrorInvalidArgument("version-id-marker", "", "A version-id marker cannot be empty.")
		} else if !page.HasKeyMarker {
			return ErrorInvalidArgument("version-id-marker", "", "A version-id marker cannot be specified without a key marker.")
		}

	} else if page.HasKeyMarker && page.KeyMarker == "" {
		// S300004: S3 ignores everything if you pass an empty key marker so
		// let's hide that bit of ugliness from Backend.
		page = ListBucketVersionsPage{}
	}

	bucket, err := g.versioned.ListBucketVersions(bucketName, &prefix, &page)
	if err != nil {
		return err
	}

	for _, ver := range bucket.Versions {
		// S300005: S3 returns the _string_ 'null' for the version ID if the
		// bucket has never had versioning enabled. GoFakeS3 backend
		// implementers should be able to simply return the empty string;
		// GoFakeS3 itself should handle this particular bit of jank once and
		// once only.
		if ver.GetVersionID() == "" {
			ver.setVersionID("null")
		}
	}

	return g.xmlEncoder(w).Encode(bucket)
}

// CreateBucket creates a new S3 bucket in the BoltDB storage.
func (g *GoFakeS3) createBucket(bucket string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "CREATE BUCKET:", bucket)

	if err := ValidateBucketName(bucket); err != nil {
		return err
	}
	if err := g.storage.CreateBucket(bucket); err != nil {
		return err
	}

	w.Header().Set("Location", "/"+bucket)
	w.Write([]byte{})
	return nil
}

// DeleteBucket deletes the bucket in the underlying backend, if and only if it
// contains no items.
func (g *GoFakeS3) deleteBucket(bucket string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "DELETE BUCKET:", bucket)

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	// Support for Minio's DeleteBucket with force-delete header.
	forceDelete := r.Header.Get("x-minio-force-delete")
	if forceDelete == "true" {
		type forceDeleter interface {
			ForceDeleteBucket(name string) error
		}
		if f, ok := g.storage.(forceDeleter); ok {
			if err := f.ForceDeleteBucket(bucket); err != nil {
				return err
			}
		}
	}

	if err := g.storage.DeleteBucket(bucket); err != nil {
		return err
	}

	w.WriteHeader(http.StatusNoContent)
	return nil
}

// HeadBucket checks whether a bucket exists.
func (g *GoFakeS3) headBucket(bucket string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "HEAD BUCKET", bucket)
	g.log.Print(LogInfo, "bucketname:", bucket)

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	_, err := w.Write([]byte{})
	if err != nil {
		return err
	}
	return nil
}

// GetObject retrievs a bucket object.
func (g *GoFakeS3) getObject(
	bucket, object string,
	versionID VersionID,
	w http.ResponseWriter,
	r *http.Request,
) error {

	g.log.Print(LogInfo, "GET OBJECT", "Bucket:", bucket, "Object:", object)

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	rnge, err := parseRangeHeader(r.Header.Get("Range"))
	if err != nil {
		return err
	}

	var obj *Object

	{ // get object from backend
		versionID = g.unversionedNull(versionID)
		if versionID == "" {
			obj, err = g.storage.GetObject(bucket, object, rnge)
			if err != nil {
				return err
			}
		} else {
			if g.versioned == nil {
				return ErrNotImplemented
			}
			obj, err = g.versioned.GetObjectVersion(bucket, object, versionID, rnge)
			if err != nil {
				return err
			}
		}
	}

	if obj == nil {
		g.log.Print(LogErr, "unexpected nil object for key", bucket, object)
		return ErrInternal
	}
	defer func(Contents io.ReadCloser) {
		err := Contents.Close()
		if err != nil {
			g.log.Print(LogErr, "contents close", err.Error())
		}
	}(obj.Contents)

	if err := g.writeGetOrHeadObjectResponse(obj, w, r); err != nil {
		return err
	}

	// Writes Content-Length, and Content-Range if applicable:
	obj.Range.writeHeader(obj.Size, w)
	if obj.Range != nil {
		// The stored checksum covers the whole object; SDKs check it against
		// the partial body and fail.
		for hk := range w.Header() {
			if strings.HasPrefix(hk, "X-Amz-Checksum-") {
				w.Header().Del(hk)
			}
		}
		w.WriteHeader(http.StatusPartialContent)
	}

	if _, err := io.Copy(w, obj.Contents); err != nil {
		return err
	}

	return nil
}

var responseHeaderOverridesMap = map[string]string{
	"response-content-type":        "Content-Type",
	"response-content-language":    "Content-Language",
	"response-expires":             "Expires",
	"response-cache-control":       "Cache-Control",
	"response-content-disposition": "Content-Disposition",
	"response-content-encoding":    "Content-Encoding",
}

// writeGetOrHeadObjectResponse contains shared logic for constructing headers for
// a HEAD and a GET request for a /bucket/object URL.
func (g *GoFakeS3) writeGetOrHeadObjectResponse(obj *Object, w http.ResponseWriter, r *http.Request) error {
	// "If the current version of the object is a delete marker, Amazon S3
	// behaves as if the object was deleted and includes x-amz-delete-marker:
	// true in the response."
	if obj.IsDeleteMarker {
		w.Header().Set("x-amz-version-id", string(obj.VersionID))
		w.Header().Set("x-amz-delete-marker", "true")
		return KeyNotFound(obj.Name)
	}

	writeMetadataHeaders(w.Header(), obj.Metadata)

	if obj.VersionID != "" {
		w.Header().Set("x-amz-version-id", string(obj.VersionID))
	}

	etag := `"` + hex.EncodeToString(obj.Hash) + `"`
	w.Header().Set("ETag", etag)

	if r.Header.Get("If-None-Match") == etag {
		return ErrNotModified
	}

	lastModified, _ := time.Parse(http.TimeFormat, obj.Metadata["Last-Modified"])
	ifModifiedSince, _ := time.Parse(http.TimeFormat, r.Header.Get("If-Modified-Since"))
	if !lastModified.IsZero() && !ifModifiedSince.Before(lastModified) {
		return ErrNotModified
	}

	w.Header().Set("Accept-Ranges", "bytes")

	// Handle response-* query parameters to override response headers
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
	query := r.URL.Query()
	for queryParam, headerName := range responseHeaderOverridesMap {
		if v := query.Get(queryParam); v != "" {
			w.Header().Set(headerName, v)
		}
	}

	return nil
}

// unversionedNull maps the version ID of a request to the one to look up.
// Without a VersionedBackend, an object has no versions and is its own null
// version, so '?versionId=null' names the object itself. A VersionedBackend is
// given "null" as it is.
func (g *GoFakeS3) unversionedNull(versionID VersionID) VersionID {
	if g.versioned == nil && versionID == nullVersionID {
		return ""
	}
	return versionID
}

// headObject retrieves only meta information of an object and not the whole.
func (g *GoFakeS3) headObject(
	bucket, object string,
	versionID VersionID,
	w http.ResponseWriter,
	r *http.Request,
) error {

	g.log.Print(LogInfo, "HEAD OBJECT", bucket, object)

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	var obj *Object
	var err error
	versionID = g.unversionedNull(versionID)
	if versionID == "" {
		obj, err = g.storage.HeadObject(bucket, object)
	} else if g.versioned == nil {
		return ErrNotImplemented
	} else {
		obj, err = g.versioned.HeadObjectVersion(bucket, object, versionID)
	}
	if err != nil {
		return err
	}
	if obj == nil {
		g.log.Print(LogErr, "unexpected nil object for key", bucket, object)
		return ErrInternal
	}
	defer obj.Contents.Close()

	if err := g.writeGetOrHeadObjectResponse(obj, w, r); err != nil {
		return err
	}

	// HeadObject does not fetch a ranged body, but S3 still honours the Range
	// header on HEAD: it responds with 206 and a Content-Range/Content-Length
	// scoped to the requested range. Resolve the range against the object size.
	rngeReq, err := parseRangeHeader(r.Header.Get("Range"))
	if err != nil {
		return err
	}
	rnge, err := rngeReq.Range(obj.Size)
	if err != nil {
		return err
	}

	// Writes Content-Length, and Content-Range if a range applies:
	rnge.writeHeader(obj.Size, w)
	if rnge != nil {
		w.WriteHeader(http.StatusPartialContent)
	}

	return nil
}

// createObjectBrowserUpload allows objects to be created from a multipart upload initiated
// by a browser form.
func (g *GoFakeS3) createObjectBrowserUpload(bucket string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "CREATE OBJECT THROUGH BROWSER UPLOAD")

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	const _24MB = (1 << 20) * 24 // maximum amount of memory before temp files are used
	if err := r.ParseMultipartForm(_24MB); nil != err {
		return ErrMalformedPOSTRequest
	}

	keyValues := r.MultipartForm.Value["key"]
	if len(keyValues) != 1 {
		return ErrIncorrectNumberOfFilesInPostRequest
	}
	key := keyValues[0]

	g.log.Print(LogInfo, "(BUC)", bucket)
	g.log.Print(LogInfo, "(KEY)", key)

	fileValues := r.MultipartForm.File["file"]
	if len(fileValues) != 1 {
		return ErrIncorrectNumberOfFilesInPostRequest
	}
	fileHeader := fileValues[0]

	infile, err := fileHeader.Open()
	if err != nil {
		return err
	}
	defer infile.Close()

	meta, err := metadataHeaders(r.MultipartForm.Value, g.timeSource.Now(), g.metadataSizeLimit)
	if err != nil {
		return err
	}
	// The metadata size limit does not cover the tags, so their own limits
	// have to hold here as well.
	if err := validateTaggingHeader(meta); err != nil {
		return err
	}
	// A form sends the tags of the object in the field 'tagging', as the XML
	// that PutObjectTagging takes.
	if values := r.MultipartForm.Value["tagging"]; len(values) > 0 && values[0] != "" {
		tags, err := parseTaggingXML([]byte(values[0]))
		if err != nil {
			return err
		}
		if err := validateTags(tags); err != nil {
			return err
		}
		meta[taggingMetaKey] = encodeTags(tags)
	}

	if len(key) > KeySizeLimit {
		return ResourceError(ErrKeyTooLong, key)
	}

	// FIXME: how does Content-MD5 get sent when using the browser? does it?
	rdr, err := newHashingReader(infile, "")
	if err != nil {
		return err
	}

	result, err := g.storage.PutObject(bucket, key, meta, rdr, fileHeader.Size, nil)
	if err != nil {
		return err
	}
	if result.VersionID != "" {
		w.Header().Set("x-amz-version-id", string(result.VersionID))
	}

	w.Header().Set("ETag", `"`+hex.EncodeToString(rdr.Sum(nil))+`"`)
	return nil
}

// CreateObject creates a new S3 object.
func (g *GoFakeS3) createObject(bucket, object string, w http.ResponseWriter, r *http.Request) (err error) {
	g.log.Print(LogInfo, "CREATE OBJECT:", bucket, object)

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	meta, err := metadataHeaders(r.Header, g.timeSource.Now(), g.metadataSizeLimit)
	if err != nil {
		return err
	}
	dest, err := ParseWriteConditions(r.Header)
	if err != nil {
		return err
	}
	if _, ok := meta["X-Amz-Copy-Source"]; ok {
		return g.copyObject(bucket, object, meta, w, r, dest)
	}
	if err := validateTaggingHeader(meta); err != nil {
		return err
	}

	var size int64
	if !hasDecodedLength(r) {
		contentLength := r.Header.Get("Content-Length")
		if contentLength == "" {
			return ErrMissingContentLength
		}

		size, err = strconv.ParseInt(contentLength, 10, 64)
		if err != nil || size < 0 {
			w.WriteHeader(http.StatusBadRequest) // XXX: no code for this, according to s3tests
			return nil
		}
	}

	if len(object) > KeySizeLimit {
		return ResourceError(ErrKeyTooLong, object)
	}

	var md5Base64 string
	if g.integrityCheck {
		md5Base64 = r.Header.Get("Content-MD5")

		if _, ok := r.Header[textproto.CanonicalMIMEHeaderKey("Content-MD5")]; ok && md5Base64 == "" {
			return ErrInvalidDigest // Satisfies s3tests
		}
	}

	var reader io.Reader

	if sha, ok := meta["X-Amz-Content-Sha256"]; ok && isStreamingPayload(sha) {
		reader = newChunkedReader(r.Body).verifyTrailer(meta["X-Amz-Trailer"])
		size, err = strconv.ParseInt(meta["X-Amz-Decoded-Content-Length"], 10, 64)
		if err != nil || size < 0 {
			w.WriteHeader(http.StatusBadRequest) // XXX: no code for this, according to s3tests
			return nil
		}
	} else {
		reader = r.Body
	}

	// hashingReader is still needed to get the ETag even if integrityCheck
	// is set to false:
	rdr, err := newHashingReader(reader, md5Base64)
	defer r.Body.Close()
	if err != nil {
		return err
	}

	var result PutObjectResult
	if b, ok := g.storage.(ConditionalWriteBackend); dest != nil && ok {
		result, err = b.PutObjectConditional(bucket, object, meta, rdr, size, dest)
	} else {
		result, err = g.storage.PutObject(bucket, object, meta, rdr, size, dest.putConditions())
	}
	if err != nil {
		return err
	}

	if result.VersionID != "" {
		g.log.Print(LogInfo, "CREATED VERSION:", bucket, object, result.VersionID)
		w.Header().Set("x-amz-version-id", string(result.VersionID))
	}
	w.Header().Set("ETag", `"`+hex.EncodeToString(rdr.Sum(nil))+`"`)

	return nil
}

// CopyObject copies an existing S3 object
func (g *GoFakeS3) copyObject(bucket, object string, meta map[string]string, w http.ResponseWriter, r *http.Request, dest *WriteConditions) (err error) {
	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	source := meta["X-Amz-Copy-Source"]
	g.log.Print(LogInfo, "COPY:", source, "TO", bucket, object)

	if len(object) > KeySizeLimit {
		return ResourceError(ErrKeyTooLong, object)
	}

	// COPY (the default) keeps the tags or the metadata of the source,
	// REPLACE takes them from the request.
	replaceTags, err := copyDirective(r.Header, "X-Amz-Tagging-Directive", "Unknown tagging directive")
	if err != nil {
		return err
	}
	replaceMeta, err := copyDirective(r.Header, "X-Amz-Metadata-Directive", "Unknown metadata directive")
	if err != nil {
		return err
	}
	if replaceTags {
		if err := validateTaggingHeader(meta); err != nil {
			return err
		}
	}
	checksumHeader, err := copyChecksumHeader(r.Header)
	if err != nil {
		return err
	}

	// XXX No support for versionId subresource
	parts := strings.SplitN(strings.TrimPrefix(source, "/"), "/", 2)
	sourceDecoded := false
	if len(parts) < 2 {
		// The source may be fully URL-encoded (including "/" as "%2F").
		// Try decoding and splitting again.
		decoded, err := url.QueryUnescape(source)
		if err != nil {
			return err
		}
		parts = strings.SplitN(strings.TrimPrefix(decoded, "/"), "/", 2)
		sourceDecoded = true
	}
	if len(parts) < 2 {
		return ErrorMessage(ErrInvalidArgument, "X-Amz-Copy-Source must contain bucket and key separated by '/'")
	}
	srcBucket := parts[0]
	keyParts := strings.SplitN(parts[1], "?", 2)
	srcKey := keyParts[0]
	if len(keyParts) == 2 {
		srcQuery, err := url.ParseQuery(keyParts[1])
		if err != nil {
			return ErrorInvalidArgument("x-amz-copy-source", source, err.Error())
		}
		if srcQuery.Get("versionId") != "" {
			return ErrNotImplemented
		}
	}

	// Only decode the key if we didn't already decode the entire source,
	// to avoid double-decoding (which corrupts "+" characters).
	if !sourceDecoded {
		srcKey, err = url.QueryUnescape(srcKey)
		if err != nil {
			return err
		}
	}

	// prepare looks at the source and returns the metadata of the destination.
	// A SnapshotCopyBackend calls it with the object that it then copies.
	prepare := func(src *Object) (map[string]string, error) {
		// "If the current version of the object is a delete marker, Amazon S3
		// behaves as if the object was deleted."
		if src.IsDeleteMarker {
			return nil, KeyNotFound(srcKey)
		}
		if err := checkCopySource(r.Header, src); err != nil {
			return nil, err
		}
		return copyMetadata(meta, src.Metadata, replaceTags, replaceMeta, checksumHeader != ""), nil
	}

	var result CopyObjectResult
	var srcVersionID, dstVersionID VersionID
	if b, ok := directSnapshotCopyBackend(g.storage); ok {
		result, srcVersionID, dstVersionID, err = b.CopyObjectSnapshot(CopyRequest{
			SrcBucket:      srcBucket,
			SrcKey:         srcKey,
			DstBucket:      bucket,
			DstKey:         object,
			Prepare:        prepare,
			Dest:           dest,
			ChecksumHeader: checksumHeader,
		})
	} else {
		if checksumHeader != "" {
			return ErrNotImplemented
		}
		result, srcVersionID, err = g.copyObjectNative(srcBucket, srcKey, bucket, object, prepare, dest)
	}
	if err != nil {
		return err
	}

	if srcVersionID != "" {
		w.Header().Set("x-amz-copy-source-version-id", string(srcVersionID))
	}
	if dstVersionID != "" {
		w.Header().Set("x-amz-version-id", string(dstVersionID))
	}

	return g.xmlEncoder(w).Encode(result)
}

// directSnapshotCopyBackend returns storage as a SnapshotCopyBackend unless
// CopyObjectSnapshot was promoted from an embedded concrete backend AND the
// outer wrapper explicitly overrode CopyObject or CopyObjectConditional
// without declaring its own CopyObjectSnapshot.
func directSnapshotCopyBackend(storage Backend) (SnapshotCopyBackend, bool) {
	b, ok := storage.(SnapshotCopyBackend)
	if !ok {
		return nil, false
	}
	rt := reflect.TypeOf(storage)
	if isPromotedMethod(rt, "CopyObjectSnapshot") &&
		(!isPromotedMethod(rt, "CopyObject") || hasDeclaredMethod(rt, "CopyObjectConditional")) {
		return nil, false
	}
	return b, true
}

func isPromotedMethod(t reflect.Type, name string) bool {
	m, ok := t.MethodByName(name)
	if !ok {
		return false
	}
	fn := runtime.FuncForPC(m.Func.Pointer())
	if fn == nil {
		return false
	}
	file, _ := fn.FileLine(fn.Entry())
	return file == "<autogenerated>"
}

func hasDeclaredMethod(t reflect.Type, name string) bool {
	if _, ok := t.MethodByName(name); !ok {
		return false
	}
	return !isPromotedMethod(t, name)
}

// copyObjectNative copies with the CopyObject of the backend, or with its
// CopyObjectConditional if the request has conditions on the destination that
// the backend can check itself. This is the way for a backend that is not a
// SnapshotCopyBackend: it may copy in its own storage without the contents
// passing through here.
//
// The source is looked at first and read by the backend afterwards, so the
// two are not necessarily the same object. For that reason no checksum is
// computed for an x-amz-checksum-algorithm header: the contents it would
// cover are not known here. The checksums of the source are dropped then.
func (g *GoFakeS3) copyObjectNative(
	srcBucket, srcKey, bucket, object string,
	prepare func(src *Object) (map[string]string, error),
	dest *WriteConditions,
) (result CopyObjectResult, srcVersionID VersionID, err error) {
	srcObj, err := g.storage.HeadObject(srcBucket, srcKey)
	if err != nil {
		return result, "", err
	}
	if srcObj == nil {
		g.log.Print(LogErr, "unexpected nil object for key", srcBucket, srcKey)
		return result, "", ErrInternal
	}
	if srcObj.Contents != nil {
		srcObj.Contents.Close()
	}

	meta, err := prepare(srcObj)
	if err != nil {
		return result, "", err
	}

	if b, ok := g.storage.(ConditionalWriteBackend); dest != nil && ok {
		result, err = b.CopyObjectConditional(srcBucket, srcKey, bucket, object, meta, dest)
	} else {
		if dest != nil {
			if err := g.checkDestination(bucket, object, dest); err != nil {
				return result, "", err
			}
		}
		result, err = g.storage.CopyObject(srcBucket, srcKey, bucket, object, meta)
	}
	return result, srcObj.VersionID, err
}

// copyMetadata returns the metadata of the destination of a copy, from the
// metadata of the request and of the source.
func copyMetadata(request, source map[string]string, replaceTags, replaceMeta, replaceChecksum bool) map[string]string {
	meta := make(map[string]string, len(request)+len(source)+1)
	for k, v := range request {
		// The headers that describe the copy are not metadata of the
		// destination. A checksum the copy is to compute replaces any other.
		if isCopyHeader(k) || replaceChecksum && isChecksumKey(k) {
			continue
		}
		meta[k] = v
	}

	// The tags are set in either case, if only to an empty value: a backend
	// that merges the previous metadata into a PUT would otherwise keep the
	// tags of the object that the copy replaces.
	if !replaceTags {
		meta[taggingMetaKey] = taggingValue(source)
	} else if _, ok := meta[taggingMetaKey]; !ok {
		meta[taggingMetaKey] = ""
	}

	for k, v := range source {
		// ACL is not preserved
		if _, found := meta[k]; found || k == "X-Amz-Acl" || strings.EqualFold(k, taggingMetaKey) || isCopyHeader(k) {
			continue
		}
		if isChecksumKey(k) {
			// The checksums are those of the contents, which the copy keeps,
			// whatever happens to the rest of the metadata.
			if !replaceChecksum {
				meta[k] = v
			}
		} else if !replaceMeta {
			meta[k] = v
		}
	}
	return meta
}

// isChecksumKey reports whether a metadata key holds a checksum of the
// contents of an object, or describes one.
func isChecksumKey(key string) bool {
	return strings.HasPrefix(key, "X-Amz-Checksum-") || key == "X-Amz-Sdk-Checksum-Algorithm"
}

// copyChecksumHeader reads x-amz-checksum-algorithm from a CopyObject request.
// It returns the metadata key of the checksum that the copy is to store, such
// as "X-Amz-Checksum-Sha256", or nothing if the request does not ask for one.
func copyChecksumHeader(h http.Header) (string, error) {
	algorithm := h.Get("X-Amz-Checksum-Algorithm")
	if algorithm == "" {
		return "", nil
	}
	header := textproto.CanonicalMIMEHeaderKey("x-amz-checksum-" + strings.ToLower(algorithm))
	if NewChecksumHash(header) == nil {
		return "", ErrorInvalidArgument("x-amz-checksum-algorithm", algorithm, "Unknown checksum algorithm")
	}
	return header, nil
}

// copyDirective reads x-amz-tagging-directive or x-amz-metadata-directive from
// a CopyObject request and reports whether it is REPLACE. COPY is the default.
func copyDirective(h http.Header, name, unknown string) (replace bool, err error) {
	value := h.Get(name)
	switch {
	case value == "" || strings.EqualFold(value, "COPY"):
		return false, nil
	case strings.EqualFold(value, "REPLACE"):
		return true, nil
	default:
		return false, ErrorInvalidArgument(strings.ToLower(name), value, unknown)
	}
}

// isCopyHeader reports whether a metadata key is one of the CopyObject request
// headers that name the source, its preconditions, the directives or the
// checksum to compute.
func isCopyHeader(key string) bool {
	return strings.HasPrefix(key, "X-Amz-Copy-Source") ||
		key == "X-Amz-Tagging-Directive" ||
		key == "X-Amz-Metadata-Directive" ||
		key == "X-Amz-Checksum-Algorithm"
}

func (g *GoFakeS3) deleteObject(bucket, object string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "DELETE:", bucket, object)
	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	result, err := g.storage.DeleteObject(bucket, object)
	if err != nil {
		return err
	}

	if result.IsDeleteMarker {
		w.Header().Set("x-amz-delete-marker", "true")
	} else {
		w.Header().Set("x-amz-delete-marker", "false")
	}

	if result.VersionID != "" {
		w.Header().Set("x-amz-version-id", string(result.VersionID))
	}

	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (g *GoFakeS3) deleteObjectVersion(bucket, object string, version VersionID, w http.ResponseWriter, r *http.Request) error {
	if g.versioned == nil {
		if version == nullVersionID {
			// The object is its own null version.
			return g.deleteObject(bucket, object, w, r)
		}
		return ErrNotImplemented
	}

	g.log.Print(LogInfo, "DELETE VERSION:", bucket, object, version)
	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	result, err := g.versioned.DeleteObjectVersion(bucket, object, version)
	if err != nil {
		return err
	}
	g.log.Print(LogInfo, "DELETED VERSION:", bucket, object, version)

	if result.IsDeleteMarker {
		w.Header().Set("x-amz-delete-marker", "true")
	} else {
		w.Header().Set("x-amz-delete-marker", "false")
	}

	if result.VersionID != "" {
		w.Header().Set("x-amz-version-id", string(result.VersionID))
	}

	w.WriteHeader(http.StatusNoContent)
	return nil
}

// deleteMulti deletes multiple S3 objects from the bucket.
// https://docs.aws.amazon.com/AmazonS3/latest/API/multiobjectdeleteapi.html
func (g *GoFakeS3) deleteMulti(bucket string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "delete multi", bucket)

	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	var in DeleteRequest

	defer r.Body.Close()
	dc := xml.NewDecoder(r.Body)
	if err := dc.Decode(&in); err != nil {
		return ErrorMessage(ErrMalformedXML, err.Error())
	}

	var err error
	var out MultiDeleteResult
	if g.versioned == nil {
		keys := make([]string, len(in.Objects))
		for i, o := range in.Objects {
			keys[i] = o.Key
		}

		out, err = g.storage.DeleteMulti(bucket, keys...)
	} else {
		out, err = g.versioned.DeleteMultiVersions(bucket, in.Objects...)
	}

	if err != nil {
		return err
	}

	if in.Quiet {
		out.Deleted = nil
	}

	return g.xmlEncoder(w).Encode(out)
}

func (g *GoFakeS3) initiateMultipartUpload(bucket, object string, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "initiate multipart upload", bucket, object)

	meta, err := metadataHeaders(r.Header, g.timeSource.Now(), g.metadataSizeLimit)
	if err != nil {
		return err
	}
	if err := validateTaggingHeader(meta); err != nil {
		return err
	}
	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	uploadID, err := g.uploader.CreateMultipartUpload(bucket, object, meta)
	if err != nil {
		return err
	}
	out := InitiateMultipartUploadResult{
		UploadID: uploadID,
		Bucket:   bucket,
		Key:      object,
	}
	return g.xmlEncoder(w).Encode(out)
}

// From the docs:
//
//	A part number uniquely identifies a part and also defines its position
//	within the object being created. If you upload a new part using the same
//	part number that was used with a previous part, the previously uploaded part
//	is overwritten. Each part must be at least 5 MB in size, except the last
//	part. There is no size limit on the last part of your multipart upload.
func (g *GoFakeS3) putMultipartUploadPart(bucket, object string, uploadID UploadID, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "put multipart upload", bucket, object, uploadID)

	partNumber, err := strconv.ParseInt(r.URL.Query().Get("partNumber"), 10, 0)
	if err != nil || partNumber <= 0 || partNumber > MaxUploadPartNumber {
		return ErrInvalidPart
	}

	if !hasDecodedLength(r) {
		size, err := strconv.ParseInt(r.Header.Get("Content-Length"), 10, 64)
		if err != nil || size <= 0 {
			return ErrMissingContentLength
		}
	}

	defer r.Body.Close()
	var rdr io.Reader = r.Body
	uploadSize := r.ContentLength

	if isStreamingPayload(r.Header.Get("X-Amz-Content-Sha256")) {
		rdr = newChunkedReader(r.Body).verifyTrailer(r.Header.Get("X-Amz-Trailer"))
		decoded, err := strconv.ParseInt(r.Header.Get("X-Amz-Decoded-Content-Length"), 10, 64)
		if err != nil || decoded < 0 {
			w.WriteHeader(http.StatusBadRequest)
			return nil
		}
		uploadSize = decoded
	}

	if g.integrityCheck {
		md5Base64 := r.Header.Get("Content-MD5")
		if _, ok := r.Header[textproto.CanonicalMIMEHeaderKey("Content-MD5")]; ok && md5Base64 == "" {
			return ErrInvalidDigest // Satisfies s3tests
		}

		if md5Base64 != "" {
			var err error
			rdr, err = newHashingReader(rdr, md5Base64)
			if err != nil {
				return err
			}
		}
	}

	etag, err := g.uploader.UploadPart(bucket, object, uploadID, int(partNumber), uploadSize, rdr)
	if err != nil {
		return err
	}

	w.Header().Add("ETag", etag)
	return nil
}

// Reports whether r is a streaming (aws-chunked) upload that
// announces its payload size in X-Amz-Decoded-Content-Length. Such requests
// may legitimately omit Content-Length, e.g. when sent with
// Transfer-Encoding: chunked over TLS.
func hasDecodedLength(r *http.Request) bool {
	return isStreamingPayload(r.Header.Get("X-Amz-Content-Sha256")) &&
		r.Header.Get("X-Amz-Decoded-Content-Length") != ""
}

func (g *GoFakeS3) abortMultipartUpload(bucket, object string, uploadID UploadID, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "abort multipart upload", bucket, object, uploadID)
	if err := g.uploader.AbortMultipartUpload(bucket, object, uploadID); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (g *GoFakeS3) completeMultipartUpload(bucket, object string, uploadID UploadID, w http.ResponseWriter, r *http.Request) error {
	g.log.Print(LogInfo, "complete multipart upload", bucket, object, uploadID)

	var in CompleteMultipartUploadRequest
	if err := g.xmlDecodeBody(r.Body, &in); err != nil {
		return err
	}

	dest, err := ParseWriteConditions(r.Header)
	if err != nil {
		return err
	}
	var versionID VersionID
	var etag string
	if b, ok := g.uploader.(ConditionalMultipartBackend); dest != nil && ok {
		versionID, etag, err = b.CompleteMultipartUploadConditional(bucket, object, uploadID, &in, dest)
	} else {
		if dest != nil {
			if err := g.checkDestination(bucket, object, dest); err != nil {
				return err
			}
		}
		versionID, etag, err = g.uploader.CompleteMultipartUpload(bucket, object, uploadID, &in)
	}
	if err != nil {
		return err
	}

	if versionID != "" {
		w.Header().Set("x-amz-version-id", string(versionID))
	}

	protocol := "http"
	if r.TLS != nil {
		protocol = "https"
	}

	var location string
	if g.hostBucket {
		location = fmt.Sprintf("%s://%s/%s", protocol, r.Host, object)
	} else {
		location = fmt.Sprintf("%s://%s/%s/%s", protocol, r.Host, bucket, object)
	}

	return g.xmlEncoder(w).Encode(&CompleteMultipartUploadResult{
		ETag:     etag,
		Bucket:   bucket,
		Key:      object,
		Location: location,
	})
}

func (g *GoFakeS3) listMultipartUploads(bucket string, w http.ResponseWriter, r *http.Request) error {
	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	query := r.URL.Query()
	prefix := prefixFromQuery(query)
	marker := uploadListMarkerFromQuery(query)

	maxUploads, err := parseClampedInt(query.Get("max-uploads"), DefaultMaxUploads, 0, MaxUploadsLimit)
	if err != nil {
		return ErrInvalidURI
	}
	if maxUploads == 0 {
		maxUploads = DefaultMaxUploads
	}

	out, err := g.uploader.ListMultipartUploads(bucket, marker, prefix, maxUploads)
	if err != nil {
		return err
	}

	return g.xmlEncoder(w).Encode(out)
}

func (g *GoFakeS3) listMultipartUploadParts(bucket, object string, uploadID UploadID, w http.ResponseWriter, r *http.Request) error {
	if err := g.ensureBucketExists(bucket); err != nil {
		return err
	}

	query := r.URL.Query()

	marker, err := parseClampedInt(query.Get("part-number-marker"), 0, 0, math.MaxInt64)
	if err != nil {
		return ErrInvalidURI
	}

	maxParts, err := parseClampedInt(query.Get("max-parts"), DefaultMaxUploadParts, 0, MaxUploadPartsLimit)
	if err != nil {
		return ErrInvalidURI
	}

	out, err := g.uploader.ListParts(bucket, object, uploadID, int(marker), maxParts)
	if err != nil {
		return err
	}

	return g.xmlEncoder(w).Encode(out)
}

func (g *GoFakeS3) getBucketVersioning(bucket string, w http.ResponseWriter, r *http.Request) error {
	if err := g.ensureBucketExists(bucket); err != nil { // S300007
		return err
	}

	var config VersioningConfiguration

	if g.versioned != nil {
		var err error
		config, err = g.versioned.VersioningConfiguration(bucket)
		if err != nil {
			return err
		}
	}

	return g.xmlEncoder(w).Encode(config)
}

func (g *GoFakeS3) putBucketVersioning(bucket string, w http.ResponseWriter, r *http.Request) error {
	if err := g.ensureBucketExists(bucket); err != nil { // S300007
		return err
	}

	var in VersioningConfiguration
	if err := g.xmlDecodeBody(r.Body, &in); err != nil {
		return err
	}

	if g.versioned == nil {
		if in.MFADelete == MFADeleteEnabled || in.Status == VersioningEnabled {
			// We only need to respond that this is not implemented if there's an
			// attempt to enable it. If we receive a request to disable it, or an
			// empty request, that matches the current state and has no effect so
			// we can accept it.
			return ErrNotImplemented
		} else {
			return nil
		}
	}

	g.log.Print(LogInfo, "PUT VERSIONING:", in.Status)
	return g.versioned.SetVersioningConfiguration(bucket, in)
}

func (g *GoFakeS3) ensureBucketExists(bucket string) error {
	exists, err := g.storage.BucketExists(bucket)
	if err != nil {
		return err
	}
	if !exists && g.autoBucket {
		if err := g.storage.CreateBucket(bucket); err != nil {
			g.log.Print(LogErr, "autobucket create failed:", err)
			return ResourceError(ErrNoSuchBucket, bucket)
		}
	} else if !exists {
		return ResourceError(ErrNoSuchBucket, bucket)
	}
	return nil
}

func (g *GoFakeS3) xmlEncoder(w http.ResponseWriter) *xml.Encoder {
	w.Write([]byte(xml.Header))
	w.Header().Set("Content-Type", "application/xml")

	xe := xml.NewEncoder(w)
	xe.Indent("", "  ")
	return xe
}

func (g *GoFakeS3) xmlDecodeBody(rdr io.ReadCloser, into interface{}) error {
	body, err := io.ReadAll(rdr)
	defer rdr.Close()
	if err != nil {
		return err
	}

	if err := xml.Unmarshal(body, into); err != nil {
		return ErrorMessage(ErrMalformedXML, err.Error())
	}

	return nil
}

func formatHeaderTime(t time.Time) string {
	// .Format("Mon, 2 Jan 2006 15:04:05 MST")

	tc := t.In(time.UTC)
	return tc.Format("Mon, 02 Jan 2006 15:04:05") + " GMT"
}

// metadataSize returns the size of the metadata that counts towards the
// metadata size limit. Tags have limits of their own, see validateTags, and a
// full tag set alone is larger than the default limit.
func metadataSize(meta map[string]string) int {
	total := 0
	for k, v := range meta {
		if strings.EqualFold(k, taggingMetaKey) {
			continue
		}
		total += len(k) + len(v)
	}
	return total
}

// writeMetadataHeaders writes the stored metadata to the response. User metadata goes
// out with lowercase names, as S3 sends them: clients such as boto3 build the
// Metadata keys from the header names.
func writeMetadataHeaders(h http.Header, meta map[string]string) {
	for mk, mv := range meta {
		if strings.EqualFold(mk, taggingMetaKey) || strings.EqualFold(mk, "X-Amz-Tagging-Count") {
			continue
		}
		if strings.HasPrefix(mk, "X-Amz-Meta-") {
			h[strings.ToLower(mk)] = []string{mv}
		} else {
			h.Set(mk, mv)
		}
	}

	// S3 returns only the number of tags; GetObjectTagging returns the tags.
	// They are counted once, as GetObjectTagging reads them: metadata may hold
	// the key in more than one spelling.
	if tags, _ := decodeTags(taggingValue(meta)); len(tags) > 0 {
		h.Set("x-amz-tagging-count", strconv.Itoa(len(tags)))
	}
}

func metadataHeaders(headers map[string][]string, at time.Time, sizeLimit int) (map[string]string, error) {
	meta := make(map[string]string)
	for hk, hv := range headers {
		if strings.HasPrefix(hk, "X-Amz-") ||
			hk == "Cache-Control" ||
			hk == "Content-Disposition" ||
			hk == "Content-Encoding" ||
			hk == "Content-Language" ||
			hk == "Content-Type" ||
			hk == "Expires" {
			meta[hk] = hv[0]
		}
	}
	// aws-chunked is a transport encoding, not part of the stored object so strip it.
	if ce, ok := meta["Content-Encoding"]; ok {
		var encodings []string
		for _, e := range strings.Split(ce, ",") {
			if e = strings.TrimSpace(e); e != "" && !strings.EqualFold(e, "aws-chunked") {
				encodings = append(encodings, e)
			}
		}
		if len(encodings) == 0 {
			delete(meta, "Content-Encoding")
		} else {
			meta["Content-Encoding"] = strings.Join(encodings, ",")
		}
	}
	meta["Last-Modified"] = formatHeaderTime(at)

	if sizeLimit > 0 && metadataSize(meta) > sizeLimit {
		return meta, ErrMetadataTooLarge
	}

	return meta, nil
}

func listBucketPageFromQuery(query url.Values) (page ListBucketPage, rerr error) {
	maxKeys, err := parseClampedInt(query.Get("max-keys"), DefaultMaxBucketKeys, 0, MaxBucketKeys)
	if err != nil {
		return page, err
	}

	page.MaxKeys = maxKeys

	if _, page.HasMarker = query["marker"]; page.HasMarker {
		// List Objects V1 uses marker only:
		page.Marker = query.Get("marker")

	} else if _, page.HasMarker = query["continuation-token"]; page.HasMarker {
		// List Objects V2 uses continuation-token preferentially, or
		// start-after if continuation-token is missing. continuation-token is
		// an opaque value that looks like this: 1ueGcxLPRx1Tr/XYExHnhbYLgveDs2J/wm36Hy4vbOwM=.
		// This just looks like base64 junk so we just cheat and base64 encode
		// the next marker and hide it in a continuation-token.
		tok, err := base64.URLEncoding.DecodeString(query.Get("continuation-token"))
		if err != nil {
			// FIXME: log
			return page, ErrInvalidToken // FIXME: confirm for sure what AWS does here
		}
		page.Marker = string(tok)

	} else if _, page.HasMarker = query["start-after"]; page.HasMarker {
		// List Objects V2 uses start-after if continuation-token is missing:
		page.Marker = query.Get("start-after")
	}

	return page, nil
}

func listBucketVersionsPageFromQuery(query url.Values) (page ListBucketVersionsPage, rerr error) {
	maxKeys, err := parseClampedInt(query.Get("max-keys"), DefaultMaxBucketVersionKeys, 0, MaxBucketVersionKeys)
	if err != nil {
		return page, err
	}

	page.MaxKeys = maxKeys
	page.KeyMarker = query.Get("key-marker")
	page.VersionIDMarker = VersionID(query.Get("version-id-marker"))
	_, page.HasKeyMarker = query["key-marker"]
	_, page.HasVersionIDMarker = query["version-id-marker"]

	return page, nil
}
