package main

import (
	"context"
	"errors"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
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
		BaseEndpoint: aws.String(ts.URL),
		Region:       "us-east-1",
		Credentials:  credentials.NewStaticCredentialsProvider("test", "test", ""),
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

func TestContextS3ClientDefault(t *testing.T) {
	ctx := &Context{
		Context: context.Background(),
		config: Config{
			S3Endpoint:  "http://127.0.0.1:9000",
			S3Region:    "us-east-1",
			S3PathStyle: true,
			Verbose:     true,
		},
		rand: rand.New(rand.NewSource(1)),
	}
	if client := ctx.S3Client(); client == nil {
		t.Fatal("expected non-nil default S3 client")
	}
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

	t.Run("seedVersionedPair PutObject error", func(t *testing.T) {
		httpClient := &http.Client{Transport: failingPutTransport{base: http.DefaultTransport}}
		ctx := newTestAssumerContext(t, "assumer-put-fail", true, httpClient)
		if _, _, _, err := ctx.seedVersionedPair(ctx.S3Client(), "assumer-put-fail", 1); !errors.Is(err, errInjectedPut) {
			t.Fatalf("expected injected PutObject error from seedVersionedPair, got %v", err)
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
