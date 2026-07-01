package metadatadb

import (
	"context"
	"time"

	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/logging"
	"github.com/block/cachew/internal/s3client"
)

// RegisterS3 registers the S3 metadata backend.
func RegisterS3(r *Registry, clientProvider s3client.ClientProvider) {
	Register(r, "s3", "Stores metadata state in S3 with periodic sync",
		func(ctx context.Context, config S3BackendConfig) (*S3Backend, error) {
			return NewS3Backend(ctx, clientProvider, config)
		})
}

// S3Backend stores metadata state in S3.
type S3Backend struct {
	*repositoryBackend
}

var _ Backend = (*S3Backend)(nil)

// S3BackendConfig configures the S3 metadata backend.
type S3BackendConfig struct {
	Bucket       string        `hcl:"bucket" help:"S3 bucket name."`
	LockTTL      time.Duration `hcl:"lock-ttl,optional" help:"TTL for namespace locks." default:"30s"`
	SyncInterval time.Duration `hcl:"sync-interval,optional" help:"Interval between periodic syncs." default:"30s"`
}

// NewS3Backend creates an S3 metadata backend.
func NewS3Backend(ctx context.Context, clientProvider s3client.ClientProvider, config S3BackendConfig) (*S3Backend, error) {
	if config.LockTTL == 0 {
		config.LockTTL = 30 * time.Second
	}
	if config.SyncInterval == 0 {
		config.SyncInterval = 30 * time.Second
	}
	repository, err := s3client.NewRepository(ctx, clientProvider, config.Bucket)
	if err != nil {
		return nil, errors.Wrap(err, "create S3 repository")
	}
	logging.FromContext(ctx).InfoContext(ctx, "Constructing S3 metadata backend",
		"repository", repository.String(), "bucket", config.Bucket, "prefix", repositoryMetadataPrefix,
		"lock-ttl", config.LockTTL, "sync-interval", config.SyncInterval)
	return &S3Backend{repositoryBackend: newRepositoryBackend(ctx, repository, repositoryBackendConfig{
		lockTTL:      config.LockTTL,
		syncInterval: config.SyncInterval,
	})}, nil
}
