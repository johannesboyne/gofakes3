package main

import (
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type S300009DeleteMultipleVersionsOfMultipleObjects struct{}

func (s S300009DeleteMultipleVersionsOfMultipleObjects) Run(ctx *Context) error {
	client := ctx.S3Client()
	bucketName := ctx.Config().BucketStandard()
	bucket := aws.String(bucketName)

	prefix, keys, versions, err := ctx.seedVersionedPair(client, bucketName, 2)
	if err != nil {
		return err
	}

	objVrs := make([]s3types.ObjectIdentifier, 0, 4)
	for _, key := range keys {
		for _, vrs := range versions[key] {
			objVrs = append(objVrs, s3types.ObjectIdentifier{Key: aws.String(key), VersionId: aws.String(vrs)})
		}
	}

	{ // Sanity check version length
		rs, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
			Bucket: bucket,
			Prefix: aws.String(prefix),
		})
		if err != nil {
			return err
		}

		// We have uploaded two keys, two versions per key, total of 4
		if len(rs.Versions) != 4 {
			return fmt.Errorf("unexpected number of objects %d but expected %d", len(rs.Versions), 1)
		}
	}

	res, err := client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
		Bucket: bucket,
		Delete: &s3types.Delete{
			Objects: objVrs,
		},
	})
	if err != nil {
		return fmt.Errorf(err.Error(), res)
	}

	{ // Sanity check version length
		rs, err := client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
			Bucket: bucket,
			Prefix: aws.String(prefix),
		})
		if err != nil {
			return err
		}

		// We have deleted all of the objects so we don't expect any version
		if len(rs.Versions) > 0 {
			return fmt.Errorf("unexpected number of objects %d but expected %d:\n", len(rs.Versions), 0)
		}
	}

	return nil
}
