package main

import (
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type S300008HideDeleteMarkers struct{}

func (s S300008HideDeleteMarkers) Run(ctx *Context) error {
	client := ctx.S3Client()
	bucketName := ctx.Config().BucketStandard()
	bucket := aws.String(bucketName)

	prefix, keys, _, err := ctx.seedVersionedPair(client, bucketName, 2)
	if err != nil {
		return err
	}

	// delete one of the objects
	_, err = client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: bucket,
		Delete: &s3types.Delete{
			Objects: []s3types.ObjectIdentifier{
				{
					Key: aws.String(keys[0]),
				},
			},
		},
	})
	if err != nil {
		return err
	}

	// Verify that deleting keys[0] created a latest delete marker.
	found, err := findLatestDeleteMarker(ctx, client, bucket, prefix, keys[0])
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("expected latest delete marker for key %q", keys[0])
	}

	// make ordinary list request. It should return only the keys[1].
	page1, err := client.ListObjects(ctx, &s3.ListObjectsInput{
		Bucket: bucket,
		Prefix: aws.String(prefix),
	})
	if err != nil {
		return err
	}

	l := len(page1.Contents)
	if l != 1 {
		return fmt.Errorf("unexpected number of objects %d but expected %d", l, 1)
	}

	if aws.ToString(page1.Contents[0].Key) != keys[1] {
		return fmt.Errorf("unexpected key %q but expected %q", aws.ToString(page1.Contents[0].Key), keys[1])
	}

	return nil
}

func findLatestDeleteMarker(ctx *Context, client *s3.Client, bucket *string, prefix, key string) (bool, error) {
	var keyMarker, versionIDMarker *string
	for {
		vers, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
			Bucket:          bucket,
			Prefix:          aws.String(prefix),
			KeyMarker:       keyMarker,
			VersionIdMarker: versionIDMarker,
		})
		if err != nil {
			return false, err
		}
		if hasLatestDeleteMarker(vers.DeleteMarkers, key) {
			return true, nil
		}
		if !aws.ToBool(vers.IsTruncated) || (aws.ToString(vers.NextKeyMarker) == "" && aws.ToString(vers.NextVersionIdMarker) == "") {
			return false, nil
		}
		keyMarker = vers.NextKeyMarker
		versionIDMarker = vers.NextVersionIdMarker
	}
}

func hasLatestDeleteMarker(markers []s3types.DeleteMarkerEntry, key string) bool {
	for _, dm := range markers {
		if aws.ToString(dm.Key) == key && aws.ToBool(dm.IsLatest) {
			return true
		}
	}
	return false
}
