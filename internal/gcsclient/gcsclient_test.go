package gcsclient_test

import (
	"testing"
	"time"

	"github.com/alecthomas/assert/v2"

	"github.com/block/cachew/internal/gcsclient"
)

func TestGCSChunkSize(t *testing.T) {
	for _, test := range []struct {
		name       string
		size       int64
		configured int64
		expected   int
	}{
		{name: "default", size: -1, expected: 16 << 20},
		{name: "small known object", size: 6, configured: 16 << 20, expected: 256 << 10},
		{name: "alignment", size: -1, configured: 300 << 10, expected: 512 << 10},
	} {
		t.Run(test.name, func(t *testing.T) {
			actual, err := gcsclient.GCSChunkSizeForTest(test.size, test.configured)
			assert.NoError(t, err)
			assert.Equal(t, test.expected, actual)
		})
	}
}

func TestExtractExpiry(t *testing.T) {
	expiresAt := time.Now().UTC().Round(0)
	metadata := map[string]string{gcsclient.ExpiresMetadataKeyForTest(): expiresAt.Format(time.RFC3339Nano), "other": "value"}
	actual, err := gcsclient.ExtractExpiryForTest(metadata)
	assert.NoError(t, err)
	assert.Equal(t, expiresAt, actual)
	assert.Equal(t, map[string]string{"other": "value"}, metadata)
}

func TestExtractExpiryRejectsMalformedValue(t *testing.T) {
	_, err := gcsclient.ExtractExpiryForTest(map[string]string{gcsclient.ExpiresMetadataKeyForTest(): "invalid"})
	assert.Error(t, err)
}
