package metadatadb

import (
	"context"
	"time"

	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/gcsclient"
	"github.com/block/cachew/internal/logging"
)

// RegisterGCS registers the Google Cloud Storage metadata backend.
func RegisterGCS(r *Registry, clientProvider *gcsclient.ClientProvider) {
	Register(r, "gcs", "Stores metadata state in Google Cloud Storage with periodic sync",
		func(ctx context.Context, config GCSBackendConfig) (*GCSBackend, error) {
			return NewGCSBackend(ctx, clientProvider, config)
		})
}

// GCSBackend stores metadata state in Google Cloud Storage.
type GCSBackend struct {
	*repositoryBackend
}

var _ Backend = (*GCSBackend)(nil)

// GCSBackendConfig configures the Google Cloud Storage metadata backend.
type GCSBackendConfig struct {
	Bucket       string        `hcl:"bucket" help:"Google Cloud Storage bucket name."`
	LockTTL      time.Duration `hcl:"lock-ttl,optional" help:"TTL for namespace locks." default:"30s"`
	SyncInterval time.Duration `hcl:"sync-interval,optional" help:"Interval between periodic syncs." default:"30s"`
}

// NewGCSBackend creates a Google Cloud Storage metadata backend.
func NewGCSBackend(ctx context.Context, clientProvider *gcsclient.ClientProvider, config GCSBackendConfig) (*GCSBackend, error) {
	if config.LockTTL == 0 {
		config.LockTTL = 30 * time.Second
	}
	if config.SyncInterval == 0 {
		config.SyncInterval = 30 * time.Second
	}
	repository, err := gcsclient.NewRepository(ctx, clientProvider, config.Bucket)
	if err != nil {
		return nil, errors.Wrap(err, "create GCS repository")
	}
	logging.FromContext(ctx).InfoContext(ctx, "Constructing GCS metadata backend",
		"repository", repository.String(), "bucket", config.Bucket, "prefix", repositoryMetadataPrefix,
		"lock-ttl", config.LockTTL, "sync-interval", config.SyncInterval)
	return &GCSBackend{repositoryBackend: newRepositoryBackend(ctx, repository, repositoryBackendConfig{
		lockTTL:      config.LockTTL,
		syncInterval: config.SyncInterval,
	})}, nil
}
