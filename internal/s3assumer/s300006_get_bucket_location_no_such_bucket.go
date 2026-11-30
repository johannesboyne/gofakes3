package main

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Does GetBucketLocation return ErrNoSuchBucket when a nonexistent bucket is used?
type S300006GetBucketLocationNoSuchBucket struct{}

func (s S300006GetBucketLocationNoSuchBucket) Run(ctx *Context) error {
	client := ctx.S3Client()
	bucket := ctx.RandString(40)

	rs, err := client.GetBucketLocation(ctx, &s3.GetBucketLocationInput{
		Bucket: aws.String(bucket),
	})
	return expectNoSuchBucket(rs, err)
}
