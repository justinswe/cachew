package cache

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/httputil"
	"github.com/block/cachew/internal/objectstore"
)

type repositoryCacheConfig struct {
	maxTTL              time.Duration
	uploadConcurrency   uint
	uploadChunkSize     int64
	downloadConcurrency uint
	downloadChunkSize   int64
}

type repositoryCache struct {
	logger     *slog.Logger
	config     repositoryCacheConfig
	namespace  Namespace
	repository objectstore.Repository
}

var _ Cache = (*repositoryCache)(nil)

type objectMeta struct {
	Headers   http.Header `json:"headers,omitempty"`
	ExpiresAt time.Time   `json:"expires_at"`
}

func newRepositoryCache(
	logger *slog.Logger,
	config repositoryCacheConfig,
	repository objectstore.Repository,
) *repositoryCache {
	return &repositoryCache{logger: logger, config: config, repository: repository}
}

func (c *repositoryCache) String() string {
	return c.repository.String()
}

func (c *repositoryCache) Close() error {
	return nil
}

func (c *repositoryCache) keyToPath(namespace Namespace, key Key) string {
	hexKey := key.String()
	prefix := ""
	if namespace != "" {
		prefix = string(namespace) + "/"
	}
	return prefix + hexKey[:2] + "/" + hexKey
}

func (c *repositoryCache) statAndHeaders(ctx context.Context, key Key) (objectstore.Object, http.Header, objectMeta, error) {
	object, err := c.repository.Stat(ctx, c.keyToPath(c.namespace, key))
	if err != nil {
		return objectstore.Object{}, nil, objectMeta{}, cacheRepositoryError(errors.Wrap(err, "stat object"))
	}

	headers := make(http.Header)
	if headersJSON := metadataValue(object.Metadata, "Headers"); headersJSON != "" {
		if err := json.Unmarshal([]byte(headersJSON), &headers); err != nil {
			return objectstore.Object{}, nil, objectMeta{}, errors.Wrap(err, "unmarshal headers")
		}
	}

	meta, err := c.readMeta(ctx, c.namespace, key)
	if err != nil {
		return objectstore.Object{}, nil, objectMeta{}, err
	}
	maps.Copy(headers, meta.Headers)
	if meta.ExpiresAt.IsZero() {
		meta.ExpiresAt = object.ExpiresAt
	}
	if !meta.ExpiresAt.IsZero() && time.Now().After(meta.ExpiresAt) {
		return objectstore.Object{}, nil, objectMeta{}, errors.Join(os.ErrNotExist, c.Delete(ctx, key))
	}
	if headers.Get("Last-Modified") == "" && !object.LastModified.IsZero() {
		headers.Set("Last-Modified", object.LastModified.UTC().Format(http.TimeFormat))
	}
	return object, headers, meta, nil
}

func (c *repositoryCache) Stat(ctx context.Context, key Key, opts ...Option) (http.Header, error) {
	object, headers, _, err := c.statAndHeaders(ctx, key)
	if err != nil {
		return nil, err
	}
	headers.Set("Content-Length", strconv.FormatInt(object.Size, 10))
	if h, err := conditionalShortCircuit(headers, opts); err != nil {
		return h, err
	}
	return headers, nil
}

func (c *repositoryCache) Open(ctx context.Context, key Key, opts ...Option) (io.ReadCloser, http.Header, error) {
	object, headers, meta, err := c.statAndHeaders(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	headers.Set("Content-Length", strconv.FormatInt(object.Size, 10))

	if !meta.ExpiresAt.IsZero() {
		now := time.Now()
		if meta.ExpiresAt.Sub(now) < c.config.maxTTL/2 {
			newExpiresAt := ceilSecond(now.Add(c.config.maxTTL))
			refreshHeaders := make(http.Header)
			if etag := meta.Headers.Get(ETagKey); etag != "" {
				refreshHeaders.Set(ETagKey, etag)
			}
			refreshMeta := objectMeta{Headers: refreshHeaders, ExpiresAt: newExpiresAt}
			go func() {
				bgCtx := context.WithoutCancel(ctx)
				if err := c.writeMeta(bgCtx, c.namespace, key, refreshMeta); err != nil {
					c.logger.WarnContext(bgCtx, "Failed to refresh object expiration", "key", key, "error", err)
				}
			}()
		}
	}

	if h, err := conditionalShortCircuit(headers, opts); err != nil {
		return nil, h, err
	}
	start, length, partial, rangeErr := rangeShortCircuit(headers, object.Size, opts)
	if rangeErr != nil {
		return nil, headers, rangeErr
	}
	objectName := c.keyToPath(c.namespace, key)
	if partial {
		reader, err := c.rangeGetReader(ctx, objectName, start, length, object.Version)
		return reader, headers, err
	}
	reader, err := c.parallelGetReader(ctx, objectName, object.Size, object.Version)
	return reader, headers, err
}

func (c *repositoryCache) metaPath(namespace Namespace, key Key) string {
	return c.keyToPath(namespace, key) + ".meta"
}

func (c *repositoryCache) writeMeta(ctx context.Context, namespace Namespace, key Key, meta objectMeta) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return errors.Wrap(err, "marshal metadata")
	}
	err = c.repository.Put(ctx, c.metaPath(namespace, key), bytes.NewReader(data), int64(len(data)), objectstore.PutOptions{
		ContentType: "application/json",
	})
	return errors.Wrap(err, "put metadata object")
}

func (c *repositoryCache) readMeta(ctx context.Context, namespace Namespace, key Key) (objectMeta, error) {
	reader, err := c.repository.Get(ctx, c.metaPath(namespace, key), objectstore.GetOptions{})
	if errors.Is(err, objectstore.ErrNotFound) {
		return objectMeta{}, nil
	}
	if err != nil {
		return objectMeta{}, errors.Wrap(err, "get metadata object")
	}
	data, readErr := io.ReadAll(reader)
	err = errors.Join(readErr, reader.Close())
	if errors.Is(err, objectstore.ErrNotFound) {
		return objectMeta{}, nil
	}
	if err != nil {
		return objectMeta{}, errors.Wrap(err, "read metadata object")
	}
	var meta objectMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return objectMeta{}, errors.Wrap(err, "unmarshal metadata")
	}
	return meta, nil
}

func ceilSecond(t time.Time) time.Time {
	if t.Nanosecond() == 0 {
		return t
	}
	return t.Truncate(time.Second).Add(time.Second)
}

func (c *repositoryCache) Create(ctx context.Context, key Key, headers http.Header, ttl time.Duration) (Writer, error) {
	if ttl > c.config.maxTTL || ttl == 0 {
		ttl = c.config.maxTTL
	}
	clonedHeaders := httputil.FilterHeaders(headers, httputil.TransportHeaders...)
	ctx, cancel := context.WithCancelCause(ctx)
	pr, pw := io.Pipe()
	writer := &repositoryWriter{
		cache:     c,
		key:       key,
		namespace: c.namespace,
		pipe:      pw,
		expiresAt: ceilSecond(time.Now().Add(ttl)),
		headers:   clonedHeaders,
		etag:      newETagWriter(),
		ctx:       ctx,
		cancel:    cancel,
		errCh:     make(chan error, 1),
	}
	go writer.upload(pr, bufio.NewReaderSize(pr, 8<<20))
	return writer, nil
}

func (c *repositoryCache) Delete(ctx context.Context, key Key) error {
	if err := c.repository.Delete(ctx, c.keyToPath(c.namespace, key)); err != nil {
		return errors.Wrap(err, "remove object")
	}
	_ = c.repository.Delete(ctx, c.metaPath(c.namespace, key)) //nolint:errcheck
	return nil
}

func (c *repositoryCache) Stats(_ context.Context) (Stats, error) {
	return Stats{}, ErrStatsUnavailable
}

func (c *repositoryCache) Namespace(namespace Namespace) Cache {
	clone := *c
	clone.namespace = namespace
	return &clone
}

func (c *repositoryCache) ListNamespaces(_ context.Context) ([]string, error) {
	return nil, ErrStatsUnavailable
}

type repositoryWriter struct {
	cache     *repositoryCache
	key       Key
	namespace Namespace
	pipe      *io.PipeWriter
	expiresAt time.Time
	headers   http.Header
	etag      *etagWriter
	ctx       context.Context
	cancel    context.CancelCauseFunc
	errCh     chan error
	uploadErr error
	closed    bool
}

func (w *repositoryWriter) Write(p []byte) (int, error) {
	n, err := w.pipe.Write(p)
	if n > 0 {
		w.etag.WriteBytes(p[:n])
	}
	if err == nil {
		return n, nil
	}
	select {
	case uploadErr := <-w.errCh:
		if uploadErr != nil {
			w.uploadErr = uploadErr
			return n, uploadErr
		}
	default:
	}
	return n, errors.WithStack(err)
}

func (w *repositoryWriter) Abort(err error) error {
	w.cancel(err)
	return w.Close()
}

func (w *repositoryWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if err := w.pipe.Close(); err != nil {
		return errors.Wrap(err, "close upload pipe")
	}
	if w.uploadErr != nil {
		return w.uploadErr
	}
	if err := <-w.errCh; err != nil {
		return err
	}
	if w.ctx.Err() != nil {
		return errors.WithStack(context.Cause(w.ctx))
	}
	w.etag.SetETag(w.headers)
	metaHeaders := make(http.Header)
	metaHeaders.Set(ETagKey, w.headers.Get(ETagKey))
	return w.cache.writeMeta(w.ctx, w.namespace, w.key, objectMeta{Headers: metaHeaders, ExpiresAt: w.expiresAt})
}

func megabytes(value uint) (int64, error) {
	if uint64(value) > uint64(math.MaxInt64>>20) {
		return 0, errors.New("size in megabytes is too large")
	}
	return int64(value) << 20, nil // #nosec G115 -- the conversion is bounded above.
}

func (w *repositoryWriter) upload(pipe *io.PipeReader, reader io.Reader) {
	var uploadErr error
	defer func() { _ = pipe.CloseWithError(uploadErr) }()
	metadata := make(map[string]string)
	if len(w.headers) > 0 {
		headersJSON, err := json.Marshal(w.headers)
		if err != nil {
			uploadErr = errors.Wrap(err, "marshal headers")
			w.errCh <- uploadErr
			return
		}
		metadata["Headers"] = string(headersJSON)
	}
	uploadErr = w.cache.repository.Put(
		w.ctx,
		w.cache.keyToPath(w.namespace, w.key),
		reader,
		-1,
		objectstore.PutOptions{
			Metadata:          metadata,
			ExpiresAt:         w.expiresAt,
			ChunkSize:         w.cache.config.uploadChunkSize,
			UploadConcurrency: w.cache.config.uploadConcurrency,
			VerifyChecksum:    true,
		},
	)
	if uploadErr != nil {
		uploadErr = errors.Wrap(uploadErr, "put object")
	}
	w.errCh <- uploadErr
}

func metadataValue(metadata map[string]string, key string) string {
	for candidate, value := range metadata {
		if strings.EqualFold(candidate, key) {
			return value
		}
	}
	return ""
}

func cacheRepositoryError(err error) error {
	if errors.Is(err, objectstore.ErrNotFound) {
		return errors.Join(os.ErrNotExist, err)
	}
	return err
}
