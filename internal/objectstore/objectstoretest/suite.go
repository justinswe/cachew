package objectstoretest

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"

	"github.com/block/cachew/internal/objectstore"
)

// Suite verifies the provider-neutral repository contract.
func Suite(t *testing.T, newRepository func(*testing.T) objectstore.Repository) {
	t.Helper()
	t.Run("RoundTrip", func(t *testing.T) {
		repository := newRepository(t)
		expiresAt := time.Now().Add(time.Hour).Round(0)
		err := repository.Put(t.Context(), "object", bytes.NewReader([]byte("hello world")), 11, objectstore.PutOptions{
			Metadata:  map[string]string{"header": "value"},
			ExpiresAt: expiresAt,
		})
		assert.NoError(t, err)
		object, err := repository.Stat(t.Context(), "object")
		assert.NoError(t, err)
		assert.Equal(t, int64(11), object.Size)
		metadataValue := ""
		for key, value := range object.Metadata {
			if strings.EqualFold(key, "header") {
				metadataValue = value
			}
		}
		assert.Equal(t, "value", metadataValue)
		assert.True(t, object.ExpiresAt.Sub(expiresAt).Abs() < time.Second)
		assert.NotZero(t, object.Version)
		reader, err := repository.Get(t.Context(), "object", objectstore.GetOptions{Version: object.Version})
		assert.NoError(t, err)
		data, err := io.ReadAll(reader)
		assert.NoError(t, err)
		assert.NoError(t, reader.Close())
		assert.Equal(t, "hello world", string(data))
	})

	t.Run("Range", func(t *testing.T) {
		repository := newRepository(t)
		assert.NoError(t, repository.Put(t.Context(), "object", bytes.NewReader([]byte("0123456789")), 10, objectstore.PutOptions{}))
		object, err := repository.Stat(t.Context(), "object")
		assert.NoError(t, err)
		reader, err := repository.Get(t.Context(), "object", objectstore.GetOptions{
			Range:   &objectstore.ByteRange{Offset: 3, Length: 4},
			Version: object.Version,
		})
		assert.NoError(t, err)
		data, err := io.ReadAll(reader)
		assert.NoError(t, err)
		assert.NoError(t, reader.Close())
		assert.Equal(t, "3456", string(data))
	})

	t.Run("Conditions", func(t *testing.T) {
		repository := newRepository(t)
		put := func(data string, options objectstore.PutOptions) error {
			return repository.Put(t.Context(), "object", bytes.NewReader([]byte(data)), int64(len(data)), options)
		}
		assert.NoError(t, put("one", objectstore.PutOptions{IfNotExists: true}))
		assert.IsError(t, put("two", objectstore.PutOptions{IfNotExists: true}), objectstore.ErrPreconditionFailed)
		object, err := repository.Stat(t.Context(), "object")
		assert.NoError(t, err)
		assert.NoError(t, put("two", objectstore.PutOptions{IfVersion: object.Version}))
		assert.IsError(t, put("three", objectstore.PutOptions{IfVersion: object.Version}), objectstore.ErrPreconditionFailed)
	})

	t.Run("MissingAndDelete", func(t *testing.T) {
		repository := newRepository(t)
		_, err := repository.Stat(t.Context(), "missing")
		assert.IsError(t, err, objectstore.ErrNotFound)
		reader, err := repository.Get(t.Context(), "missing", objectstore.GetOptions{})
		if err == nil {
			_, err = io.ReadAll(reader)
			_ = reader.Close()
		}
		assert.IsError(t, err, objectstore.ErrNotFound)
		assert.NoError(t, repository.Delete(t.Context(), "missing"))
		assert.NoError(t, repository.Put(t.Context(), "object", bytes.NewReader(nil), 0, objectstore.PutOptions{}))
		assert.NoError(t, repository.Delete(t.Context(), "object"))
		_, err = repository.Stat(t.Context(), "object")
		assert.IsError(t, err, objectstore.ErrNotFound)
	})
}
