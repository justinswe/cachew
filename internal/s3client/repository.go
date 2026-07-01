package s3client

import (
	"context"
	"io"
	"maps"
	"net/http"
	"os"

	"github.com/alecthomas/errors"
	"github.com/minio/minio-go/v7"

	"github.com/block/cachew/internal/objectstore"
)

// NewRepository creates a bucket-scoped S3 object repository.
func NewRepository(ctx context.Context, clientProvider ClientProvider, bucket string) (objectstore.Repository, error) {
	client, err := clientProvider()
	if err != nil {
		return nil, errors.Wrap(err, "create S3 client")
	}
	exists, err := client.BucketExists(ctx, bucket)
	if err != nil {
		return nil, errors.Wrap(err, "check S3 bucket")
	}
	if !exists {
		return nil, errors.Errorf("bucket %s does not exist", bucket)
	}
	return &repository{client: client, bucket: bucket}, nil
}

type repository struct {
	client *minio.Client
	bucket string
}

var _ objectstore.Repository = (*repository)(nil)

func (r *repository) String() string {
	return "s3:" + r.client.EndpointURL().Host + "/" + r.bucket
}

func (r *repository) Stat(ctx context.Context, key string) (objectstore.Object, error) {
	info, err := r.client.StatObject(ctx, r.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return objectstore.Object{}, normalizeError(err)
	}
	return objectstore.Object{
		Size:         info.Size,
		LastModified: info.LastModified,
		Version:      objectstore.Version(info.ETag),
		Metadata:     maps.Clone(info.UserMetadata),
		ExpiresAt:    info.Expires,
	}, nil
}

func (r *repository) Get(ctx context.Context, key string, options objectstore.GetOptions) (io.ReadCloser, error) {
	opts := minio.GetObjectOptions{}
	if options.Range != nil {
		if options.Range.Offset < 0 || options.Range.Length <= 0 {
			return nil, errors.New("invalid object byte range")
		}
		if err := opts.SetRange(options.Range.Offset, options.Range.Offset+options.Range.Length-1); err != nil {
			return nil, errors.Wrap(err, "set object range")
		}
	}
	if options.Version != "" {
		if err := opts.SetMatchETag(string(options.Version)); err != nil {
			return nil, errors.Wrap(err, "set object version")
		}
	}
	object, err := r.client.GetObject(ctx, r.bucket, key, opts)
	if err != nil {
		return nil, normalizeError(err)
	}
	return &reader{object: object}, nil
}

func (r *repository) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	size int64,
	options objectstore.PutOptions,
) error {
	if err := options.Validate(); err != nil {
		return errors.Wrap(err, "validate put options")
	}
	opts := minio.PutObjectOptions{
		ContentType:  options.ContentType,
		UserMetadata: maps.Clone(options.Metadata),
		Expires:      options.ExpiresAt,
	}
	if options.VerifyChecksum {
		opts.AutoChecksum = minio.ChecksumCRC64NVME
	}
	if options.UploadConcurrency > 1 {
		opts.ConcurrentStreamParts = true
		opts.NumThreads = options.UploadConcurrency
		opts.PartSize = uint64(options.ChunkSize) // #nosec G115 -- validated cache configuration is non-negative.
	}
	if options.IfVersion != "" {
		opts.SetMatchETag(string(options.IfVersion))
	} else if options.IfNotExists {
		opts.SetMatchETagExcept("*")
	}
	_, err := r.client.PutObject(ctx, r.bucket, key, reader, size, opts)
	return normalizeError(err)
}

func (r *repository) Delete(ctx context.Context, key string) error {
	return normalizeError(r.client.RemoveObject(ctx, r.bucket, key, minio.RemoveObjectOptions{}))
}

type reader struct {
	object *minio.Object
}

func (r *reader) Read(p []byte) (int, error) {
	n, err := r.object.Read(p)
	if err == nil || errors.Is(err, io.EOF) {
		return n, err //nolint:wrapcheck
	}
	return n, normalizeError(err)
}

func (r *reader) Close() error {
	return errors.WithStack(r.object.Close())
}

func normalizeError(err error) error {
	if err == nil {
		return nil
	}
	response := minio.ToErrorResponse(err)
	if response.StatusCode == http.StatusNotFound || response.Code == "NoSuchKey" || errors.Is(err, os.ErrNotExist) {
		return errors.WithStack(objectstore.ErrNotFound)
	}
	if response.StatusCode == http.StatusPreconditionFailed || response.Code == "PreconditionFailed" {
		return errors.WithStack(objectstore.ErrPreconditionFailed)
	}
	return errors.WithStack(err)
}
