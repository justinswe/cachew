//go:build integration

package cache_test

import (
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"

	"github.com/block/cachew/internal/cache"
	"github.com/block/cachew/internal/cache/cachetest"
	"github.com/block/cachew/internal/gcsclient/gcsclienttest"
)

func TestGCSCache(t *testing.T) {
	provider, bucket := gcsclienttest.Start(t)
	cachetest.Suite(t, func(t *testing.T) cache.Cache {
		backend, err := cache.NewGCS(t.Context(), cache.GCSConfig{
			Bucket:              bucket,
			MaxTTL:              3 * time.Second,
			UploadChunkSizeMB:   16,
			DownloadConcurrency: 4,
			DownloadPartSizeMB:  32,
		}, provider)
		assert.NoError(t, err)
		return backend
	})
}
