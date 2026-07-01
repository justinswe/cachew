package cache

import (
	"context"
	"time"

	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/gcsclient"
	"github.com/block/cachew/internal/logging"
)

// RegisterGCS registers the Google Cloud Storage cache backend.
func RegisterGCS(r *Registry, clientProvider *gcsclient.ClientProvider) {
	Register(r, "gcs", "Caches objects in Google Cloud Storage", func(ctx context.Context, config GCSConfig) (*GCS, error) {
		return NewGCS(ctx, config, clientProvider)
	})
}

// GCSConfig contains cache-specific Google Cloud Storage settings.
type GCSConfig struct {
	Bucket              string        `hcl:"bucket" help:"Google Cloud Storage bucket name."`
	MaxTTL              time.Duration `hcl:"max-ttl,optional" help:"Maximum time-to-live for entries in the GCS cache." default:"1h"`
	UploadChunkSizeMB   uint          `hcl:"upload-chunk-size-mb,optional" help:"Streaming upload chunk size in megabytes." default:"16"`
	DownloadConcurrency uint          `hcl:"download-concurrency,optional" help:"Number of concurrent range-GET workers for downloads." default:"8"`
	DownloadPartSizeMB  uint          `hcl:"download-part-size-mb,optional" help:"Size of each parallel range-GET request in megabytes." default:"32"`
}

// GCS is a Google Cloud Storage-backed cache.
type GCS struct {
	*repositoryCache
}

var _ Cache = (*GCS)(nil)

// NewGCS creates a Google Cloud Storage-backed cache.
func NewGCS(ctx context.Context, config GCSConfig, clientProvider *gcsclient.ClientProvider) (*GCS, error) {
	if config.MaxTTL == 0 {
		config.MaxTTL = time.Hour
	}
	if config.UploadChunkSizeMB == 0 {
		config.UploadChunkSizeMB = 16
	}
	if config.UploadChunkSizeMB < 1 {
		return nil, errors.New("upload-chunk-size-mb must be at least 1MB")
	}
	if config.DownloadConcurrency == 0 {
		config.DownloadConcurrency = 8
	}
	if config.DownloadPartSizeMB == 0 {
		config.DownloadPartSizeMB = 32
	}
	uploadChunkSize, err := megabytes(config.UploadChunkSizeMB)
	if err != nil {
		return nil, errors.Wrap(err, "upload-chunk-size-mb")
	}
	downloadPartSize, err := megabytes(config.DownloadPartSizeMB)
	if err != nil {
		return nil, errors.Wrap(err, "download-part-size-mb")
	}
	repository, err := gcsclient.NewRepository(ctx, clientProvider, config.Bucket)
	if err != nil {
		return nil, errors.Wrap(err, "create GCS repository")
	}
	logging.FromContext(ctx).InfoContext(ctx, "Constructing GCS cache",
		"repository", repository.String(), "bucket", config.Bucket, "max-ttl", config.MaxTTL,
		"upload-chunk-size-mb", config.UploadChunkSizeMB,
		"download-concurrency", config.DownloadConcurrency, "download-part-size-mb", config.DownloadPartSizeMB)
	return &GCS{repositoryCache: newRepositoryCache(logging.FromContext(ctx), repositoryCacheConfig{
		maxTTL:              config.MaxTTL,
		uploadConcurrency:   1,
		uploadChunkSize:     uploadChunkSize,
		downloadConcurrency: config.DownloadConcurrency,
		downloadChunkSize:   downloadPartSize,
	}, repository)}, nil
}
