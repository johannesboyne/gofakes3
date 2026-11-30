package main

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// Does GetBucketVersioning return ErrNoSuchBucket when a nonexistent bucket is used?
// Does PutBucketVersioning return ErrNoSuchBucket when a nonexistent bucket is used?
type S300007BucketVersioningNoSuchBucket struct{}

func (s S300007BucketVersioningNoSuchBucket) Run(ctx *Context) error {
	client := ctx.S3Client()
	bucket := ctx.RandString(40)

	// GetBucketVersioning
	getRs, err := client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{
		Bucket: aws.String(bucket),
	})
	if err := expectNoSuchBucket(getRs, err); err != nil {
		return err
	}

	// PutBucketVersioning
	putRs, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket: aws.String("gofakes3.shabbyrobe.org"),
		VersioningConfiguration: &s3types.VersioningConfiguration{
			Status: s3types.BucketVersioningStatusEnabled,
		},
	})
	return expectNoSuchBucket(putRs, err)
}
