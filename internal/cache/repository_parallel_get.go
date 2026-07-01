package cache

import (
	"context"
	"io"

	"github.com/alecthomas/errors"
	"golang.org/x/sync/errgroup"

	"github.com/block/cachew/internal/objectstore"
)

func (c *repositoryCache) parallelGetReader(
	ctx context.Context,
	objectName string,
	size int64,
	version objectstore.Version,
) (io.ReadCloser, error) {
	if size <= c.config.downloadChunkSize {
		reader, err := c.repository.Get(ctx, objectName, objectstore.GetOptions{Version: version})
		return reader, cacheRepositoryError(errors.Wrap(err, "get object"))
	}
	downloadCtx, cancel := context.WithCancel(ctx)
	pipeReader, pipeWriter := io.Pipe()
	go func() {
		err := c.parallelGet(downloadCtx, objectName, size, version, pipeWriter)
		cancel()
		_ = pipeWriter.CloseWithError(err)
	}()
	return &cancelReadCloser{ReadCloser: pipeReader, cancel: cancel}, nil
}

func (c *repositoryCache) rangeGetReader(
	ctx context.Context,
	objectName string,
	start int64,
	length int64,
	version objectstore.Version,
) (io.ReadCloser, error) {
	reader, err := c.repository.Get(ctx, objectName, objectstore.GetOptions{
		Range:   &objectstore.ByteRange{Offset: start, Length: length},
		Version: version,
	})
	return reader, cacheRepositoryError(errors.Wrap(err, "get object range"))
}

type cancelReadCloser struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelReadCloser) Close() error {
	c.cancel()
	return errors.Wrap(c.ReadCloser.Close(), "close parallel get reader")
}

func (c *repositoryCache) parallelGet(
	ctx context.Context,
	objectName string,
	size int64,
	version objectstore.Version,
	writer io.Writer,
) error {
	chunkSize := c.config.downloadChunkSize
	numChunks := int((size + chunkSize - 1) / chunkSize)
	numWorkers := min(int(c.config.downloadConcurrency), numChunks) // #nosec G115 -- operator-supplied tuning is bounded in practice.
	results := make([]chan []byte, numChunks)
	for i := range results {
		results[i] = make(chan []byte, 1)
	}
	work := make(chan int, numChunks)
	for i := range numChunks {
		work <- i
	}
	close(work)

	group, groupCtx := errgroup.WithContext(ctx)
	for range numWorkers {
		group.Go(func() error {
			for sequence := range work {
				if groupCtx.Err() != nil {
					return errors.WithStack(groupCtx.Err())
				}
				start := int64(sequence) * chunkSize
				length := min(chunkSize, size-start)
				reader, err := c.repository.Get(groupCtx, objectName, objectstore.GetOptions{
					Range:   &objectstore.ByteRange{Offset: start, Length: length},
					Version: version,
				})
				if err != nil {
					return errors.Errorf("get range %d-%d: %w", start, start+length-1, cacheRepositoryError(err))
				}
				data, readErr := io.ReadAll(reader)
				if err := errors.Join(readErr, reader.Close()); err != nil {
					return errors.Wrap(cacheRepositoryError(err), "read chunk")
				}
				if int64(len(data)) != length {
					return errors.Errorf("short range %d-%d: read %d bytes", start, start+length-1, len(data))
				}
				results[sequence] <- data
			}
			return nil
		})
	}
	group.Go(func() error {
		for _, result := range results {
			select {
			case data := <-result:
				if _, err := writer.Write(data); err != nil {
					return errors.Wrap(err, "write chunk")
				}
			case <-groupCtx.Done():
				return errors.WithStack(groupCtx.Err())
			}
		}
		return nil
	})
	return errors.Wrap(group.Wait(), "parallel get")
}
