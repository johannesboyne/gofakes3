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

	// make ordinary list request across all pages. It should return only keys[1].
	contents, err := listAllObjects(ctx, client, bucket, prefix)
	if err != nil {
		return err
	}

	l := len(contents)
	if l != 1 {
		return fmt.Errorf("unexpected number of objects %d but expected %d", l, 1)
	}

	if aws.ToString(contents[0].Key) != keys[1] {
		return fmt.Errorf("unexpected key %q but expected %q", aws.ToString(contents[0].Key), keys[1])
	}

	return nil
}

type versionPageMarker struct {
	key       string
	versionID string
}

func findLatestDeleteMarker(ctx *Context, client *s3.Client, bucket *string, prefix, key string) (bool, error) {
	var (
		keyMarker       *string
		versionIDMarker *string
		seen            = map[versionPageMarker]struct{}{}
	)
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
		if aws.ToBool(vers.IsTruncated) && aws.ToString(vers.NextKeyMarker) == "" {
			return false, fmt.Errorf("truncated ListObjectVersions response missing NextKeyMarker")
		}
		if hasLatestDeleteMarker(vers.DeleteMarkers, key) {
			return true, nil
		}
		if !aws.ToBool(vers.IsTruncated) {
			return false, nil
		}
		next := versionPageMarker{
			key:       aws.ToString(vers.NextKeyMarker),
			versionID: aws.ToString(vers.NextVersionIdMarker),
		}
		if _, dup := seen[next]; dup {
			return false, fmt.Errorf("repeated ListObjectVersions continuation marker (%q, %q)", next.key, next.versionID)
		}
		seen[next] = struct{}{}
		keyMarker = vers.NextKeyMarker
		versionIDMarker = vers.NextVersionIdMarker
	}
}

func listAllObjects(ctx *Context, client *s3.Client, bucket *string, prefix string) ([]s3types.Object, error) {
	var (
		all    []s3types.Object
		marker *string
		seen   = map[string]struct{}{}
	)
	for {
		page, err := client.ListObjects(ctx, &s3.ListObjectsInput{
			Bucket: bucket,
			Prefix: aws.String(prefix),
			Marker: marker,
		})
		if err != nil {
			return nil, err
		}
		all = append(all, page.Contents...)
		if !aws.ToBool(page.IsTruncated) {
			return all, nil
		}
		next := nextListObjectsMarker(page)
		if next == "" {
			return nil, fmt.Errorf("truncated ListObjects response missing continuation marker")
		}
		if _, dup := seen[next]; dup {
			return nil, fmt.Errorf("repeated ListObjects continuation marker %q", next)
		}
		seen[next] = struct{}{}
		marker = aws.String(next)
	}
}

func nextListObjectsMarker(page *s3.ListObjectsOutput) string {
	if next := aws.ToString(page.NextMarker); next != "" {
		return next
	}
	if len(page.Contents) > 0 {
		return aws.ToString(page.Contents[len(page.Contents)-1].Key)
	}
	return ""
}

func hasLatestDeleteMarker(markers []s3types.DeleteMarkerEntry, key string) bool {
	for _, dm := range markers {
		if aws.ToString(dm.Key) == key && aws.ToBool(dm.IsLatest) {
			return true
		}
	}
	return false
}
