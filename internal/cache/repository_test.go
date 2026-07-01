package cache_test

import (
	"testing"

	"github.com/block/cachew/internal/cache"
	"github.com/block/cachew/internal/cache/cachetest"
	"github.com/block/cachew/internal/objectstore/objectstoretest"
)

func TestRepositoryCache(t *testing.T) {
	cachetest.Suite(t, func(*testing.T) cache.Cache {
		return cache.NewRepositoryCacheForTest(objectstoretest.NewMemory())
	})
}
