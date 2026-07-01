package cache

import (
	"log/slog"
	"time"

	"github.com/block/cachew/internal/objectstore"
)

// NewRepositoryCacheForTest creates a repository-backed cache for external tests.
func NewRepositoryCacheForTest(repository objectstore.Repository) Cache {
	return newRepositoryCache(slog.Default(), repositoryCacheConfig{
		maxTTL:              3 * time.Second,
		uploadConcurrency:   1,
		uploadChunkSize:     5 << 20,
		downloadConcurrency: 4,
		downloadChunkSize:   32 << 20,
	}, repository)
}
