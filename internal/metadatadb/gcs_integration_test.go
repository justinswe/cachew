//go:build integration

package metadatadb_test

import (
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"

	"github.com/block/cachew/internal/gcsclient/gcsclienttest"
	"github.com/block/cachew/internal/metadatadb"
	"github.com/block/cachew/internal/metadatadb/metadatadbtest"
)

func TestGCSBackend(t *testing.T) {
	provider, bucket := gcsclienttest.Start(t)
	metadatadbtest.Suite(t, func(t *testing.T, count int) []metadatadb.Backend {
		backends := make([]metadatadb.Backend, count)
		for i := range backends {
			backend, err := metadatadb.NewGCSBackend(t.Context(), provider, metadatadb.GCSBackendConfig{
				Bucket:       bucket,
				LockTTL:      5 * time.Second,
				SyncInterval: time.Hour,
			})
			assert.NoError(t, err)
			backends[i] = backend
		}
		return backends
	})
}
