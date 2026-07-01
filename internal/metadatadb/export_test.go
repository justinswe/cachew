package metadatadb

import (
	"context"
	"log/slog"
	"time"

	"github.com/block/cachew/internal/logging"
	"github.com/block/cachew/internal/objectstore"
)

// NewRepositoryBackendForTest creates a repository-backed metadata backend for external tests.
func NewRepositoryBackendForTest(ctx context.Context, repository objectstore.Repository) Backend {
	ctx = logging.ContextWithLogger(ctx, slog.Default())
	return newRepositoryBackend(ctx, repository, repositoryBackendConfig{
		lockTTL:      5 * time.Second,
		syncInterval: time.Hour,
	})
}
