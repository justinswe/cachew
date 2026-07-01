package metadatadb_test

import (
	"testing"

	"github.com/block/cachew/internal/metadatadb"
	"github.com/block/cachew/internal/metadatadb/metadatadbtest"
	"github.com/block/cachew/internal/objectstore/objectstoretest"
)

func TestRepositoryBackend(t *testing.T) {
	repository := objectstoretest.NewMemory()
	metadatadbtest.Suite(t, func(t *testing.T, count int) []metadatadb.Backend {
		backends := make([]metadatadb.Backend, count)
		for i := range backends {
			backends[i] = metadatadb.NewRepositoryBackendForTest(t.Context(), repository)
		}
		return backends
	})
}
