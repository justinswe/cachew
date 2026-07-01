// Package gcsclient provides shared Google Cloud Storage client and repository construction.
package gcsclient

import (
	"context"
	"io"
	"maps"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"github.com/alecthomas/errors"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/cachew/internal/logging"
	"github.com/block/cachew/internal/objectstore"
)

const expiresMetadataKey = "cachew-expires-at"

// ClientProvider lazily constructs and owns a shared GCS client.
type ClientProvider struct {
	ctx    context.Context
	once   sync.Once
	mu     sync.Mutex
	client *storage.Client
	err    error
	closed bool
}

// NewClientProvider creates a lazy GCS client provider using Application Default Credentials.
func NewClientProvider(ctx context.Context) *ClientProvider {
	return &ClientProvider{ctx: ctx}
}

// Client returns the shared GCS client, constructing it at most once.
func (p *ClientProvider) Client() (*storage.Client, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, errors.New("GCS client provider is closed")
	}
	p.once.Do(func() {
		p.client, p.err = NewClient(p.ctx)
	})
	return p.client, p.err
}

// Close closes the shared GCS client if it was constructed.
func (p *ClientProvider) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	p.closed = true
	if p.client == nil {
		return nil
	}
	return errors.Wrap(p.client.Close(), "close GCS client")
}

// NewClient constructs a GCS client using the gRPC API and Application Default Credentials.
func NewClient(ctx context.Context) (*storage.Client, error) {
	logging.FromContext(ctx).InfoContext(ctx, "Constructing shared GCS client", "transport", "grpc")
	client, err := storage.NewGRPCClient(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "create GCS client")
	}
	return client, nil
}

// NewRepository creates a bucket-scoped GCS object repository.
func NewRepository(ctx context.Context, provider *ClientProvider, bucket string) (objectstore.Repository, error) {
	client, err := provider.Client()
	if err != nil {
		return nil, err
	}
	if _, err := client.Bucket(bucket).Attrs(ctx); err != nil {
		if errors.Is(err, storage.ErrBucketNotExist) || status.Code(err) == codes.NotFound {
			return nil, errors.Errorf("bucket %s does not exist", bucket)
		}
		return nil, errors.Wrap(err, "check GCS bucket")
	}
	return &repository{bucket: client.Bucket(bucket), bucketName: bucket}, nil
}

type repository struct {
	bucket     *storage.BucketHandle
	bucketName string
}

var _ objectstore.Repository = (*repository)(nil)

func (r *repository) String() string {
	return "gcs:" + r.bucketName
}

func (r *repository) Stat(ctx context.Context, key string) (objectstore.Object, error) {
	attrs, err := r.bucket.Object(key).Attrs(ctx)
	if err != nil {
		return objectstore.Object{}, normalizeError(err)
	}
	metadata := maps.Clone(attrs.Metadata)
	expiresAt, err := extractExpiry(metadata)
	if err != nil {
		return objectstore.Object{}, errors.Wrap(err, "read GCS object expiry")
	}
	return objectstore.Object{
		Size:         attrs.Size,
		LastModified: attrs.Updated,
		Version:      objectstore.Version(strconv.FormatInt(attrs.Generation, 10)),
		Metadata:     metadata,
		ExpiresAt:    expiresAt,
	}, nil
}

func (r *repository) Get(ctx context.Context, key string, options objectstore.GetOptions) (io.ReadCloser, error) {
	object := r.bucket.Object(key)
	if options.Version != "" {
		generation, err := strconv.ParseInt(string(options.Version), 10, 64)
		if err != nil {
			return nil, errors.Wrap(err, "parse GCS object generation")
		}
		object = object.Generation(generation)
	}
	if options.Range == nil {
		reader, err := object.NewReader(ctx)
		return reader, normalizeError(err)
	}
	if options.Range.Offset < 0 || options.Range.Length <= 0 {
		return nil, errors.New("invalid object byte range")
	}
	reader, err := object.NewRangeReader(ctx, options.Range.Offset, options.Range.Length)
	return reader, normalizeError(err)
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
	object := r.bucket.Object(key)
	if options.IfVersion != "" {
		generation, err := strconv.ParseInt(string(options.IfVersion), 10, 64)
		if err != nil {
			return errors.Wrap(err, "parse GCS object generation")
		}
		object = object.If(storage.Conditions{GenerationMatch: generation})
	} else if options.IfNotExists {
		object = object.If(storage.Conditions{DoesNotExist: true})
	}

	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	writer := object.NewWriter(writeCtx)
	writer.ContentType = options.ContentType
	writer.Metadata = maps.Clone(options.Metadata)
	if !options.ExpiresAt.IsZero() {
		if writer.Metadata == nil {
			writer.Metadata = map[string]string{}
		}
		writer.Metadata[expiresMetadataKey] = options.ExpiresAt.UTC().Format(time.RFC3339Nano)
	}
	chunkSize, err := gcsChunkSize(size, options.ChunkSize)
	if err != nil {
		cancel()
		return err
	}
	writer.ChunkSize = chunkSize

	_, copyErr := io.Copy(writer, reader)
	if copyErr != nil {
		cancel()
	}
	closeErr := writer.Close()
	return errors.Join(normalizeError(copyErr), normalizeError(closeErr))
}

func (r *repository) Delete(ctx context.Context, key string) error {
	err := r.bucket.Object(key).Delete(ctx)
	if errors.Is(err, storage.ErrObjectNotExist) || status.Code(err) == codes.NotFound {
		return nil
	}
	return normalizeError(err)
}

func gcsChunkSize(size, configured int64) (int, error) {
	const alignment = int64(256 << 10)
	chunkSize := configured
	if size >= 0 && (chunkSize == 0 || size < chunkSize) {
		chunkSize = max(size, alignment)
	}
	if chunkSize == 0 {
		chunkSize = 16 << 20
	}
	chunkSize = ((chunkSize + alignment - 1) / alignment) * alignment
	if chunkSize > int64(math.MaxInt) {
		return 0, errors.New("GCS upload chunk size is too large")
	}
	return int(chunkSize), nil
}

func extractExpiry(metadata map[string]string) (time.Time, error) {
	value := metadata[expiresMetadataKey]
	delete(metadata, expiresMetadataKey)
	if value == "" {
		return time.Time{}, nil
	}
	expiresAt, err := time.Parse(time.RFC3339Nano, value)
	return expiresAt, errors.WithStack(err)
}

func normalizeError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrObjectNotExist) || status.Code(err) == codes.NotFound {
		return errors.WithStack(objectstore.ErrNotFound)
	}
	if status.Code(err) == codes.FailedPrecondition || status.Code(err) == codes.AlreadyExists {
		return errors.WithStack(objectstore.ErrPreconditionFailed)
	}
	var apiError *googleapi.Error
	if errors.As(err, &apiError) {
		switch apiError.Code {
		case http.StatusNotFound:
			return errors.WithStack(objectstore.ErrNotFound)
		case http.StatusConflict, http.StatusPreconditionFailed:
			return errors.WithStack(objectstore.ErrPreconditionFailed)
		}
	}
	return errors.WithStack(err)
}
