package cache

import (
	"context"
	"runtime"
	"time"

	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/logging"
	"github.com/block/cachew/internal/s3client"
)

// RegisterS3 registers the S3 cache backend.
func RegisterS3(r *Registry, clientProvider s3client.ClientProvider) {
	Register(r, "s3", "Caches objects in S3", func(ctx context.Context, config S3Config) (*S3, error) {
		return NewS3(ctx, config, clientProvider)
	})
}

// S3Config contains cache-specific S3 settings.
type S3Config struct {
	Bucket              string        `hcl:"bucket" help:"S3 bucket name."`
	MaxTTL              time.Duration `hcl:"max-ttl,optional" help:"Maximum time-to-live for entries in the S3 cache (defaults to 1 hour)." default:"1h"`
	UploadConcurrency   uint          `hcl:"upload-concurrency,optional" help:"Number of concurrent workers for multi-part uploads (0 = use all CPU cores, defaults to 1)." default:"1"`
	UploadPartSizeMB    uint          `hcl:"upload-part-size-mb,optional" help:"Size of each part for multi-part uploads in megabytes (defaults to 16MB, minimum 5MB)." default:"16"`
	DownloadConcurrency uint          `hcl:"download-concurrency,optional" help:"Number of concurrent range-GET workers for downloads (defaults to 8)." default:"8"`
	DownloadPartSizeMB  uint          `hcl:"download-part-size-mb,optional" help:"Size of each parallel range-GET request in megabytes (defaults to 32MB)." default:"32"`
}

// S3 is an S3-backed cache.
type S3 struct {
	*repositoryCache
}

var _ Cache = (*S3)(nil)

// NewS3 creates an S3-backed cache while preserving the existing S3 configuration and object layout.
func NewS3(ctx context.Context, config S3Config, clientProvider s3client.ClientProvider) (*S3, error) {
	if config.UploadConcurrency == 0 {
		config.UploadConcurrency = uint(max(runtime.NumCPU(), 1)) // #nosec G115 -- NumCPU is positive and bounded.
	}
	if config.UploadPartSizeMB < 5 {
		return nil, errors.New("upload-part-size-mb must be at least 5MB (S3 minimum part size)")
	}
	if config.DownloadConcurrency == 0 {
		config.DownloadConcurrency = 8
	}
	if config.DownloadPartSizeMB == 0 {
		config.DownloadPartSizeMB = 32
	}
	uploadPartSize, err := megabytes(config.UploadPartSizeMB)
	if err != nil {
		return nil, errors.Wrap(err, "upload-part-size-mb")
	}
	downloadPartSize, err := megabytes(config.DownloadPartSizeMB)
	if err != nil {
		return nil, errors.Wrap(err, "download-part-size-mb")
	}
	repository, err := s3client.NewRepository(ctx, clientProvider, config.Bucket)
	if err != nil {
		return nil, errors.Wrap(err, "create S3 repository")
	}
	logging.FromContext(ctx).InfoContext(ctx, "Constructing S3 cache",
		"repository", repository.String(), "bucket", config.Bucket, "max-ttl", config.MaxTTL,
		"upload-concurrency", config.UploadConcurrency, "upload-part-size-mb", config.UploadPartSizeMB,
		"download-concurrency", config.DownloadConcurrency, "download-part-size-mb", config.DownloadPartSizeMB)
	return &S3{repositoryCache: newRepositoryCache(logging.FromContext(ctx), repositoryCacheConfig{
		maxTTL:              config.MaxTTL,
		uploadConcurrency:   config.UploadConcurrency,
		uploadChunkSize:     uploadPartSize,
		downloadConcurrency: config.DownloadConcurrency,
		downloadChunkSize:   downloadPartSize,
	}, repository)}, nil
}
