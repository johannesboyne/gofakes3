package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"regexp"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/logging"
)

type Context struct {
	context.Context
	config    Config
	rand      *rand.Rand
	client    *s3.Client
	logWriter io.Writer
}

func (c *Context) Config() Config           { return c.config }
func (c *Context) Rand() *rand.Rand         { return c.rand }
func (c *Context) RandString(sz int) string { return hex.EncodeToString(c.RandBytes(sz)[:sz]) }

func (c *Context) RandBytes(sz int) []byte {
	out := make([]byte, sz)
	c.rand.Read(out)
	return out
}

type failingHTTPClient struct {
	err error
}

func (f failingHTTPClient) Do(*http.Request) (*http.Response, error) {
	return nil, f.err
}

var sensitiveHeaderRE = regexp.MustCompile(`(?im)^((?:authorization|x-amz-security-token)\s*:\s*)[^\r\n]*`)

type redactingLogger struct {
	out io.Writer
}

func (l redactingLogger) Logf(classification logging.Classification, format string, v ...interface{}) {
	msg := sensitiveHeaderRE.ReplaceAllString(fmt.Sprintf(format, v...), "${1}[REDACTED]")
	fmt.Fprintf(l.out, "%s %s\n", classification, msg)
}

func newFailingS3Client(c Config, err error) *s3.Client {
	region := c.S3Region
	if region == "" {
		region = "us-east-1"
	}
	failCfg := aws.Config{
		Region:           region,
		Credentials:      aws.AnonymousCredentials{},
		RetryMaxAttempts: 1,
		HTTPClient:       failingHTTPClient{err: fmt.Errorf("load AWS config: %w", err)},
	}
	return s3.NewFromConfig(failCfg, func(options *s3.Options) {
		options.UsePathStyle = c.S3PathStyle
	})
}

func (c *Context) verboseLogger() logging.Logger {
	logOut := c.logWriter
	if logOut == nil {
		logOut = os.Stderr
	}
	return redactingLogger{out: logOut}
}

func (c *Context) S3Client() *s3.Client {
	if c.client != nil {
		return c.client
	}

	reqCtx := c.Context
	if reqCtx == nil {
		reqCtx = context.Background()
	}

	var opts []func(*awsconfig.LoadOptions) error
	if c.config.S3Region != "" {
		opts = append(opts, awsconfig.WithRegion(c.config.S3Region))
	}
	cfg, err := awsconfig.LoadDefaultConfig(reqCtx, opts...)
	if err != nil {
		return newFailingS3Client(c.config, err)
	}
	if c.config.S3Endpoint != "" && cfg.Credentials != nil {
		if _, credErr := cfg.Credentials.Retrieve(reqCtx); credErr != nil {
			cfg.Credentials = aws.AnonymousCredentials{}
		}
	}
	if c.config.Verbose {
		cfg.Logger = c.verboseLogger()
		cfg.ClientLogMode = aws.LogRequestWithBody
	}

	return s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.UsePathStyle = c.config.S3PathStyle
		if c.config.S3Endpoint != "" {
			options.BaseEndpoint = aws.String(c.config.S3Endpoint)
		}
	})
}

func (c *Context) EnsureVersioningEnabled(client *s3.Client, bucket string) error {
	vers, err := c.getBucketVersioning(client, bucket)
	if err != nil {
		return err
	}

	if vers.Status != s3types.BucketVersioningStatusEnabled {
		if _, err := client.PutBucketVersioning(c, &s3.PutBucketVersioningInput{
			Bucket: aws.String(bucket),
			VersioningConfiguration: &s3types.VersioningConfiguration{
				Status: s3types.BucketVersioningStatusEnabled,
			},
		}); err != nil {
			return err
		}
	}

	return nil
}

func (c *Context) EnsureVersioningNeverEnabled(client *s3.Client, bucket string) error {
	vers, err := c.getBucketVersioning(client, bucket)
	if err != nil {
		return err
	}

	if vers.Status != "" {
		return fmt.Errorf("unexpected status, found %q", vers.Status)
	}

	return nil
}

func (c *Context) getBucketVersioning(client *s3.Client, bucket string) (*s3.GetBucketVersioningOutput, error) {
	vers, err := client.GetBucketVersioning(c, &s3.GetBucketVersioningInput{Bucket: aws.String(bucket)})
	if err != nil {
		return nil, err
	}

	status := vers.Status
	if status != "" && status != s3types.BucketVersioningStatusEnabled && status != s3types.BucketVersioningStatusSuspended {
		return nil, fmt.Errorf("unexpected status %q", status)
	}
	mfaDelete := vers.MFADelete
	if mfaDelete != "" && mfaDelete != "Disabled" {
		return nil, fmt.Errorf("unexpected MFADelete %q", vers.MFADelete)
	}

	return vers, nil
}

func expectNoSuchBucket(rs any, err error) error {
	if err == nil {
		return fmt.Errorf("expected NoSuchBucket, but call succeeded: %+v", rs)
	}
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "NoSuchBucket" {
		return fmt.Errorf("expected NoSuchBucket, found %w", err)
	}
	return nil
}

func appendDistinctVersion(existing []string, key string, versionID *string) ([]string, error) {
	ver := aws.ToString(versionID)
	if ver == "" || ver == "null" {
		return nil, fmt.Errorf("missing version ID for key %q", key)
	}
	if slices.Contains(existing, ver) {
		return nil, fmt.Errorf("duplicate version ID %q for key %q", ver, key)
	}
	return append(existing, ver), nil
}

func (c *Context) seedVersionedPair(client *s3.Client, bucket string, versionsPerKey int) (prefix string, keys []string, versions map[string][]string, err error) {
	if err := c.EnsureVersioningEnabled(client, bucket); err != nil {
		return "", nil, nil, err
	}

	prefix = c.RandString(10) + "/"
	keys = []string{prefix + c.RandString(20), prefix + c.RandString(20)}
	versions = make(map[string][]string, len(keys))
	bucketPtr := aws.String(bucket)

	for _, key := range keys {
		for i := 0; i < versionsPerKey; i++ {
			body := c.RandBytes(32)
			vrs, err := client.PutObject(c, &s3.PutObjectInput{
				Key:    aws.String(key),
				Bucket: bucketPtr,
				Body:   bytes.NewReader(body),
			})
			if err != nil {
				return "", nil, nil, err
			}
			versions[key], err = appendDistinctVersion(versions[key], key, vrs.VersionId)
			if err != nil {
				return "", nil, nil, err
			}
		}
	}

	return prefix, keys, versions, nil
}

type Logger struct{}

func (l Logger) Log(vs ...interface{}) {
	fmt.Println(vs...)
	fmt.Println()
}
