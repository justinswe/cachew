package s3client_test

import (
	"testing"

	"github.com/alecthomas/assert/v2"
	"github.com/minio/minio-go/v7"

	"github.com/block/cachew/internal/objectstore"
	"github.com/block/cachew/internal/objectstore/objectstoretest"
	"github.com/block/cachew/internal/s3client"
	"github.com/block/cachew/internal/s3client/s3clienttest"
)

func TestRepository(t *testing.T) {
	bucket := s3clienttest.Start(t)
	objectstoretest.Suite(t, func(t *testing.T) objectstore.Repository {
		s3clienttest.CleanBucket(t, bucket)
		repository, err := s3client.NewRepository(t.Context(), func() (*minio.Client, error) {
			return s3clienttest.Client(t), nil
		}, bucket)
		assert.NoError(t, err)
		return repository
	})
}
