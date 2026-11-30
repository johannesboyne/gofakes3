package main

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
)

func newTestAssumerContext(t *testing.T, bucket string, createBucket bool, httpClient *http.Client) *Context {
	t.Helper()

	backend := s3mem.New()
	if createBucket {
		if err := backend.CreateBucket(bucket); err != nil {
			t.Fatalf("create bucket %q: %v", bucket, err)
		}
	}

	ts := httptest.NewServer(gofakes3.New(backend, gofakes3.WithLogger(gofakes3.DiscardLog())).Server())
	t.Cleanup(ts.Close)

	cfg := aws.Config{
		BaseEndpoint:     aws.String(ts.URL),
		Region:           "us-east-1",
		Credentials:      credentials.NewStaticCredentialsProvider("test", "test", ""),
		RetryMaxAttempts: 1,
	}
	if httpClient != nil {
		cfg.HTTPClient = httpClient
	}

	client := s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.UsePathStyle = true
	})

	return &Context{
		Context: context.Background(),
		config: Config{
			S3Endpoint:         ts.URL,
			S3Region:           "us-east-1",
			S3PathStyle:        true,
			S3TestBucketPrefix: bucket,
		},
		rand:   rand.New(rand.NewSource(1)),
		client: client,
	}
}

func isValidS3BucketName(name string) bool {
	if len(name) < 3 || len(name) > 63 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if !isLower && !isDigit && c != '-' {
			return false
		}
		if (i == 0 || i == len(name)-1) && c == '-' {
			return false
		}
	}
	return true
}

type recordedRequest struct {
	method string
	bucket string
}

type recordingTransport struct {
	base http.RoundTripper
	mu   sync.Mutex
	reqs []recordedRequest
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	bucket := strings.Split(strings.TrimPrefix(req.URL.Path, "/"), "/")[0]
	r.mu.Lock()
	r.reqs = append(r.reqs, recordedRequest{method: req.Method, bucket: bucket})
	r.mu.Unlock()
	return r.base.RoundTrip(req)
}

func TestExpectNoSuchBucket(t *testing.T) {
	if err := expectNoSuchBucket("ok", nil); err == nil || !strings.Contains(err.Error(), "call succeeded") {
		t.Fatalf("expected call succeeded error, got %v", err)
	}

	plainErr := errors.New("network failure")
	if err := expectNoSuchBucket(nil, plainErr); !errors.Is(err, plainErr) {
		t.Fatalf("expected wrapped original error, got %v", err)
	}

	otherAPI := &smithy.GenericAPIError{Code: "AccessDenied", Message: "denied"}
	if err := expectNoSuchBucket(nil, otherAPI); !errors.Is(err, otherAPI) {
		t.Fatalf("expected wrapped API error for AccessDenied, got %v", err)
	}

	if err := expectNoSuchBucket(nil, &s3types.NoSuchBucket{}); err != nil {
		t.Fatalf("expected nil for *s3types.NoSuchBucket, got %v", err)
	}

	genericNoSuchBucket := &smithy.GenericAPIError{Code: "NoSuchBucket", Message: "missing"}
	if err := expectNoSuchBucket(nil, genericNoSuchBucket); err != nil {
		t.Fatalf("expected nil for GenericAPIError NoSuchBucket, got %v", err)
	}
}

func TestAppendDistinctVersion(t *testing.T) {
	if _, err := appendDistinctVersion(nil, "k", nil); err == nil {
		t.Fatal("expected error for nil version ID")
	}
	if _, err := appendDistinctVersion(nil, "k", aws.String("")); err == nil {
		t.Fatal("expected error for empty version ID")
	}
	if _, err := appendDistinctVersion(nil, "k", aws.String("null")); err == nil {
		t.Fatal("expected error for \"null\" version ID")
	}

	vers, err := appendDistinctVersion(nil, "k", aws.String("v1"))
	if err != nil || len(vers) != 1 || vers[0] != "v1" {
		t.Fatalf("unexpected result for first version: %v, %v", vers, err)
	}
	if _, err := appendDistinctVersion(vers, "k", aws.String("v1")); err == nil {
		t.Fatal("expected error for duplicate version ID")
	}
	vers, err = appendDistinctVersion(vers, "k", aws.String("v2"))
	if err != nil || len(vers) != 2 || vers[1] != "v2" {
		t.Fatalf("unexpected result for second version: %v, %v", vers, err)
	}
}

func TestContextS3ClientDefault(t *testing.T) {
	tmpDir := t.TempDir()
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
	t.Setenv("AWS_ACCESS_KEY", "")
	t.Setenv("AWS_SECRET_KEY", "")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_SECURITY_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_DEFAULT_PROFILE", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "")
	t.Setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "")
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_ENDPOINT_URL", "")
	t.Setenv("AWS_ENDPOINT_URL_S3", "")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(tmpDir, "missing-config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(tmpDir, "missing-creds"))

	t.Run("signs requests against local endpoint and overrides AWS_ENDPOINT_URL_S3", func(t *testing.T) {
		var trapHits atomic.Int64
		trapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			trapHits.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer trapSrv.Close()
		t.Setenv("AWS_ENDPOINT_URL_S3", trapSrv.URL)

		var gotAuth string
		var targetHits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			targetHits.Add(1)
			gotAuth = r.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`))
		}))
		defer srv.Close()

		ctx := &Context{
			Context: context.Background(),
			config: Config{
				S3Endpoint:  srv.URL,
				S3Region:    "us-east-1",
				S3PathStyle: true,
			},
			rand: rand.New(rand.NewSource(1)),
		}
		client := ctx.S3Client()
		if _, err := client.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: aws.String("signed-check")}); err != nil {
			t.Fatalf("GetBucketLocation failed: %v", err)
		}
		if trapHits.Load() != 0 {
			t.Fatalf("expected 0 hits on AWS_ENDPOINT_URL_S3 trap server, got %d", trapHits.Load())
		}
		if targetHits.Load() != 1 {
			t.Fatalf("expected 1 hit on explicit -endpoint server, got %d", targetHits.Load())
		}
		if !strings.HasPrefix(gotAuth, "AWS4-HMAC-SHA256 ") {
			t.Fatalf("expected SigV4 Authorization header, got %q", gotAuth)
		}
	})

	t.Run("redacts Authorization and X-Amz-Security-Token when Verbose is enabled", func(t *testing.T) {
		const sessionToken = "synthetic-session-secret-token"
		t.Setenv("AWS_SESSION_TOKEN", sessionToken)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<LocationConstraint xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`))
		}))
		defer srv.Close()

		var logBuf bytes.Buffer
		ctx := &Context{
			Context: context.Background(),
			config: Config{
				S3Endpoint:  srv.URL,
				S3Region:    "us-east-1",
				S3PathStyle: true,
				Verbose:     true,
			},
			rand:      rand.New(rand.NewSource(1)),
			logWriter: &logBuf,
		}
		client := ctx.S3Client()
		if _, err := client.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: aws.String("verbose-redact")}); err != nil {
			t.Fatalf("GetBucketLocation failed: %v", err)
		}
		logged := logBuf.String()
		if !strings.Contains(logged, "Authorization: [REDACTED]") {
			t.Fatalf("expected redacted Authorization header in verbose log, got:\n%s", logged)
		}
		if !strings.Contains(logged, "X-Amz-Security-Token: [REDACTED]") {
			t.Fatalf("expected redacted X-Amz-Security-Token header in verbose log, got:\n%s", logged)
		}
		if strings.Contains(logged, sessionToken) || strings.Contains(logged, "AKIAIOSFODNN7EXAMPLE") || strings.Contains(logged, "Signature=") {
			t.Fatalf("verbose log leaked sensitive credentials:\n%s", logged)
		}
	})

	t.Run("allows credential-free local endpoint probes", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "")

		var gotAuth string
		var gotReqs atomic.Int64
		fake := gofakes3.New(s3mem.New(), gofakes3.WithLogger(gofakes3.DiscardLog())).Server()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotReqs.Add(1)
			gotAuth = r.Header.Get("Authorization")
			fake.ServeHTTP(w, r)
		}))
		defer ts.Close()

		ctx := &Context{
			Context: context.Background(),
			config: Config{
				S3Endpoint:  ts.URL,
				S3Region:    "us-east-1",
				S3PathStyle: true,
			},
			rand: rand.New(rand.NewSource(1)),
		}
		if err := (S300006GetBucketLocationNoSuchBucket{}).Run(ctx); err != nil {
			t.Fatalf("expected credential-free local probe to succeed, got %v", err)
		}
		if gotReqs.Load() != 1 {
			t.Fatalf("expected 1 request to local server, got %d", gotReqs.Load())
		}
		if gotAuth != "" {
			t.Fatal("expected unsigned request, but Authorization header was present")
		}
	})

	t.Run("omits BaseEndpoint when endpoint flag is empty", func(t *testing.T) {
		ctx := &Context{
			config: Config{
				S3Region: "us-east-1",
				Verbose:  true,
			},
			rand: rand.New(rand.NewSource(1)),
		}
		client := ctx.S3Client()
		if client.Options().BaseEndpoint != nil {
			t.Fatalf("expected nil BaseEndpoint when S3Endpoint is empty, got %q", *client.Options().BaseEndpoint)
		}
	})

	t.Run("fails closed without network calls when default config fails to load", func(t *testing.T) {
		var trapHits atomic.Int64
		trapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			trapHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer trapSrv.Close()

		t.Setenv("AWS_ENDPOINT_URL_S3", trapSrv.URL)
		t.Setenv("AWS_MAX_ATTEMPTS", "not-a-number")

		ctx := &Context{
			Context: context.Background(),
			config:  Config{},
			rand:    rand.New(rand.NewSource(1)),
		}
		client := ctx.S3Client()
		if _, ok := client.Options().HTTPClient.(failingHTTPClient); !ok {
			t.Fatalf("expected fail-closed HTTPClient, got %T", client.Options().HTTPClient)
		}
		_, err := client.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: aws.String("cfg-err-check")})
		if err == nil || !strings.Contains(err.Error(), "load AWS config") {
			t.Fatalf("expected load AWS config error, got %v", err)
		}
		if trapHits.Load() != 0 {
			t.Fatalf("expected 0 network hits on config error, got %d", trapHits.Load())
		}
	})
}

func TestS3AssumerAgainstGoFakeS3(t *testing.T) {
	cases := []struct {
		name string
		test Test
	}{
		{"S300001GetVersionAfterVersioningSuspended", &S300001GetVersionAfterVersioningSuspended{}},
		{"S300006GetBucketLocationNoSuchBucket", S300006GetBucketLocationNoSuchBucket{}},
		{"S300007BucketVersioningNoSuchBucket", S300007BucketVersioningNoSuchBucket{}},
		{"S300008HideDeleteMarkers", S300008HideDeleteMarkers{}},
		{"S300009DeleteMultipleVersionsOfMultipleObjects", S300009DeleteMultipleVersionsOfMultipleObjects{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestAssumerContext(t, "assumer-test-bucket", true, nil)
			if err := tc.test.Run(ctx); err != nil {
				t.Fatalf("%s failed: %v", tc.name, err)
			}
		})
	}
}

func TestMissingBucketProbesUseValidConsistentNames(t *testing.T) {
	t.Run("S300006", func(t *testing.T) {
		rec := &recordingTransport{base: http.DefaultTransport}
		ctx := newTestAssumerContext(t, "assumer-test-bucket", true, &http.Client{Transport: rec})
		if err := (S300006GetBucketLocationNoSuchBucket{}).Run(ctx); err != nil {
			t.Fatalf("S300006 failed: %v", err)
		}
		if len(rec.reqs) != 1 {
			t.Fatalf("expected 1 request, got %d", len(rec.reqs))
		}
		if !isValidS3BucketName(rec.reqs[0].bucket) {
			t.Fatalf("invalid S3 bucket name %q (len=%d)", rec.reqs[0].bucket, len(rec.reqs[0].bucket))
		}
	})

	t.Run("S300007", func(t *testing.T) {
		rec := &recordingTransport{base: http.DefaultTransport}
		ctx := newTestAssumerContext(t, "assumer-test-bucket", true, &http.Client{Transport: rec})
		if err := (S300007BucketVersioningNoSuchBucket{}).Run(ctx); err != nil {
			t.Fatalf("S300007 failed: %v", err)
		}
		if len(rec.reqs) != 2 {
			t.Fatalf("expected 2 requests (GET + PUT), got %d", len(rec.reqs))
		}
		if rec.reqs[0].method != http.MethodGet || rec.reqs[1].method != http.MethodPut {
			t.Fatalf("expected GET then PUT, got %+v", rec.reqs)
		}
		if rec.reqs[0].bucket != rec.reqs[1].bucket {
			t.Fatalf("GET bucket %q != PUT bucket %q", rec.reqs[0].bucket, rec.reqs[1].bucket)
		}
		if !isValidS3BucketName(rec.reqs[0].bucket) {
			t.Fatalf("invalid S3 bucket name %q (len=%d)", rec.reqs[0].bucket, len(rec.reqs[0].bucket))
		}
	})
}

var errInjectedPut = errors.New("injected put failure")

type failingPutTransport struct {
	base http.RoundTripper
}

func (f failingPutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodPut && !req.URL.Query().Has("versioning") {
		return nil, errInjectedPut
	}
	return f.base.RoundTrip(req)
}

func newStubAssumerContext(t *testing.T, bucket string, handler http.HandlerFunc) *Context {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	client := s3.NewFromConfig(aws.Config{
		BaseEndpoint:     aws.String(srv.URL),
		Region:           "us-east-1",
		Credentials:      credentials.NewStaticCredentialsProvider("test", "test", ""),
		RetryMaxAttempts: 1,
	}, func(o *s3.Options) { o.UsePathStyle = true })

	return &Context{
		Context: context.Background(),
		config:  Config{S3TestBucketPrefix: bucket},
		rand:    rand.New(rand.NewSource(1)),
		client:  client,
	}
}

func newSeededDeleteStub(t *testing.T, bucket string, onVersions func(w http.ResponseWriter, r *http.Request, keys []string), onList func(w http.ResponseWriter, r *http.Request, keys []string)) *Context {
	t.Helper()
	var (
		versionSeq atomic.Int64
		mu         sync.Mutex
		keys       []string
	)
	return newStubAssumerContext(t, bucket, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Query().Has("versioning"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`))
		case r.Method == http.MethodPut:
			key := strings.TrimPrefix(r.URL.Path, "/"+bucket+"/")
			mu.Lock()
			if len(keys) == 0 || keys[len(keys)-1] != key {
				keys = append(keys, key)
			}
			mu.Unlock()
			w.Header().Set("x-amz-version-id", "v"+strconv.FormatInt(versionSeq.Add(1), 10))
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"/>`))
		case r.Method == http.MethodGet && r.URL.Query().Has("versions") && onVersions != nil:
			mu.Lock()
			ks := append([]string(nil), keys...)
			mu.Unlock()
			onVersions(w, r, ks)
		case r.Method == http.MethodGet && onList != nil:
			mu.Lock()
			ks := append([]string(nil), keys...)
			mu.Unlock()
			onList(w, r, ks)
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
}

func TestS3AssumerErrorPaths(t *testing.T) {
	t.Run("seedVersionedPair missing bucket", func(t *testing.T) {
		ctx := newTestAssumerContext(t, "missing-bucket", false, nil)
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err == nil {
			t.Fatal("expected error for missing bucket in S300008")
		}
		if err := (S300009DeleteMultipleVersionsOfMultipleObjects{}).Run(ctx); err == nil {
			t.Fatal("expected error for missing bucket in S300009")
		}
	})

	t.Run("seedVersionedPair respects canceled context before enabling versioning", func(t *testing.T) {
		backend := s3mem.New()
		if err := backend.CreateBucket("cancel-bucket"); err != nil {
			t.Fatalf("create bucket: %v", err)
		}
		ctx := newStubAssumerContext(t, "cancel-bucket", gofakes3.New(backend, gofakes3.WithLogger(gofakes3.DiscardLog())).Server().ServeHTTP)

		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		ctx.Context = canceled

		if _, _, _, err := ctx.seedVersionedPair(ctx.S3Client(), "cancel-bucket", 1); err == nil {
			t.Fatal("expected error for canceled context")
		}
		ver, err := backend.VersioningConfiguration("cancel-bucket")
		if err != nil {
			t.Fatalf("VersioningConfiguration: %v", err)
		}
		if ver.Status != "" {
			t.Fatalf("expected versioning to remain untouched on canceled context, got %q", ver.Status)
		}
	})

	t.Run("seedVersionedPair PutObject error", func(t *testing.T) {
		httpClient := &http.Client{Transport: failingPutTransport{base: http.DefaultTransport}}
		ctx := newTestAssumerContext(t, "assumer-put-fail", true, httpClient)
		if _, _, _, err := ctx.seedVersionedPair(ctx.S3Client(), "assumer-put-fail", 1); !errors.Is(err, errInjectedPut) {
			t.Fatalf("expected injected PutObject error from seedVersionedPair, got %v", err)
		}
	})

	t.Run("seedVersionedPair rejects missing version ID", func(t *testing.T) {
		ctx := newStubAssumerContext(t, "unversioned-stub", func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Query().Has("versioning") {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`))
				return
			}
			w.WriteHeader(http.StatusOK)
		})
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err == nil || !strings.Contains(err.Error(), "missing version ID") {
			t.Fatalf("expected missing version ID error, got %v", err)
		}
	})

	t.Run("S300008 fails on stale delete marker for deleted key", func(t *testing.T) {
		ctx := newSeededDeleteStub(t, "stale-delete-marker", func(w http.ResponseWriter, r *http.Request, keys []string) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><DeleteMarker><Key>` + keys[0] + `</Key><IsLatest>false</IsLatest></DeleteMarker></ListVersionsResult>`))
		}, nil)
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err == nil || !strings.Contains(err.Error(), "delete marker") {
			t.Fatalf("expected missing delete marker error for stale marker, got %v", err)
		}
	})

	t.Run("S300008 fails on latest delete marker for another key", func(t *testing.T) {
		ctx := newSeededDeleteStub(t, "other-delete-marker", func(w http.ResponseWriter, r *http.Request, keys []string) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><DeleteMarker><Key>` + keys[1] + `</Key><IsLatest>true</IsLatest></DeleteMarker></ListVersionsResult>`))
		}, nil)
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err == nil || !strings.Contains(err.Error(), "delete marker") {
			t.Fatalf("expected missing delete marker error for wrong key, got %v", err)
		}
	})

	t.Run("S300008 follows ListObjectVersions pagination to find delete marker", func(t *testing.T) {
		var pages atomic.Int64
		ctx := newSeededDeleteStub(t, "paginated-delete-marker",
			func(w http.ResponseWriter, r *http.Request, keys []string) {
				page := pages.Add(1)
				w.WriteHeader(http.StatusOK)
				if page == 1 {
					_, _ = w.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated><NextKeyMarker>marker-key</NextKeyMarker><NextVersionIdMarker>marker-ver</NextVersionIdMarker></ListVersionsResult>`))
					return
				}
				if r.URL.Query().Get("key-marker") != "marker-key" || r.URL.Query().Get("version-id-marker") != "marker-ver" {
					t.Errorf("unexpected pagination markers: %s", r.URL.RawQuery)
				}
				_, _ = w.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated><DeleteMarker><Key>` + keys[0] + `</Key><IsLatest>true</IsLatest></DeleteMarker></ListVersionsResult>`))
			},
			func(w http.ResponseWriter, r *http.Request, keys []string) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Contents><Key>` + keys[1] + `</Key></Contents></ListBucketResult>`))
			},
		)
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err != nil {
			t.Fatalf("expected paginated S300008 to succeed, got %v", err)
		}
		if pages.Load() != 2 {
			t.Fatalf("expected 2 ListObjectVersions pages, got %d", pages.Load())
		}
	})

	t.Run("S300008 fails on truncated ListObjectVersions missing NextKeyMarker", func(t *testing.T) {
		ctx := newSeededDeleteStub(t, "missing-ver-markers", func(w http.ResponseWriter, r *http.Request, keys []string) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated><NextVersionIdMarker>orphan-v</NextVersionIdMarker><DeleteMarker><Key>` + keys[0] + `</Key><IsLatest>true</IsLatest></DeleteMarker></ListVersionsResult>`))
		}, nil)
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err == nil || !strings.Contains(err.Error(), "missing NextKeyMarker") {
			t.Fatalf("expected missing NextKeyMarker error, got %v", err)
		}
	})

	t.Run("S300008 fails on repeated ListObjectVersions continuation markers", func(t *testing.T) {
		ctx := newSeededDeleteStub(t, "repeated-ver-markers", func(w http.ResponseWriter, r *http.Request, keys []string) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated><NextKeyMarker>same-k</NextKeyMarker><NextVersionIdMarker>same-v</NextVersionIdMarker></ListVersionsResult>`))
		}, nil)
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err == nil || !strings.Contains(err.Error(), "repeated ListObjectVersions continuation marker") {
			t.Fatalf("expected repeated continuation marker error, got %v", err)
		}
	})

	t.Run("S300008 checks all ListObjects pages and catches leaked key on page 2", func(t *testing.T) {
		var listPages atomic.Int64
		ctx := newSeededDeleteStub(t, "paginated-list-objects",
			func(w http.ResponseWriter, r *http.Request, keys []string) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><DeleteMarker><Key>` + keys[0] + `</Key><IsLatest>true</IsLatest></DeleteMarker></ListVersionsResult>`))
			},
			func(w http.ResponseWriter, r *http.Request, keys []string) {
				page := listPages.Add(1)
				w.WriteHeader(http.StatusOK)
				if page == 1 {
					_, _ = w.Write([]byte(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated><Contents><Key>` + keys[1] + `</Key></Contents></ListBucketResult>`))
					return
				}
				if r.URL.Query().Get("marker") != keys[1] {
					t.Errorf("expected marker %q on page 2, got %q", keys[1], r.URL.Query().Get("marker"))
				}
				_, _ = w.Write([]byte(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated><Contents><Key>` + keys[0] + `</Key></Contents></ListBucketResult>`))
			},
		)
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err == nil || !strings.Contains(err.Error(), "unexpected number of objects 2") {
			t.Fatalf("expected error catching leaked deleted key on page 2, got %v", err)
		}
	})

	t.Run("S300008 rejects invalid ListObjects pagination", func(t *testing.T) {
		okVersions := func(w http.ResponseWriter, r *http.Request, keys []string) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><DeleteMarker><Key>` + keys[0] + `</Key><IsLatest>true</IsLatest></DeleteMarker></ListVersionsResult>`))
		}

		ctxMissing := newSeededDeleteStub(t, "list-missing-marker", okVersions, func(w http.ResponseWriter, r *http.Request, keys []string) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated></ListBucketResult>`))
		})
		if err := (S300008HideDeleteMarkers{}).Run(ctxMissing); err == nil || !strings.Contains(err.Error(), "missing continuation marker") {
			t.Fatalf("expected missing ListObjects continuation marker error, got %v", err)
		}

		ctxRepeated := newSeededDeleteStub(t, "list-repeated-marker", okVersions, func(w http.ResponseWriter, r *http.Request, keys []string) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated><NextMarker>loop-marker</NextMarker></ListBucketResult>`))
		})
		if err := (S300008HideDeleteMarkers{}).Run(ctxRepeated); err == nil || !strings.Contains(err.Error(), "repeated ListObjects continuation marker") {
			t.Fatalf("expected repeated ListObjects continuation marker error, got %v", err)
		}

		ctxListErr := newSeededDeleteStub(t, "list-err", okVersions, nil)
		if err := (S300008HideDeleteMarkers{}).Run(ctxListErr); err == nil {
			t.Fatal("expected ListObjects error")
		}
	})

	t.Run("S300008 propagates ListObjectVersions error", func(t *testing.T) {
		ctx := newSeededDeleteStub(t, "versions-err", nil, nil)
		if err := (S300008HideDeleteMarkers{}).Run(ctx); err == nil {
			t.Fatal("expected ListObjectVersions error")
		}
	})

	t.Run("S300007 GetBucketVersioning error", func(t *testing.T) {
		ctx := newTestAssumerContext(t, "assumer-canceled", false, nil)
		canceled, cancel := context.WithCancel(context.Background())
		cancel()
		ctx.Context = canceled
		if err := (S300007BucketVersioningNoSuchBucket{}).Run(ctx); err == nil {
			t.Fatal("expected error for canceled context in S300007")
		}
	})
}
