package objectstoretest_test

import (
	"testing"

	"github.com/block/cachew/internal/objectstore"
	"github.com/block/cachew/internal/objectstore/objectstoretest"
)

func TestMemory(t *testing.T) {
	objectstoretest.Suite(t, func(*testing.T) objectstore.Repository { return objectstoretest.NewMemory() })
}
