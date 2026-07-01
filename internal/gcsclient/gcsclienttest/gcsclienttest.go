//go:build integration

package gcsclienttest

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"

	"github.com/alecthomas/assert/v2"
	"google.golang.org/api/iterator"

	"github.com/block/cachew/internal/gcsclient"
)

// Start creates a temporary live GCS bucket and a shared client provider.
func Start(t *testing.T) (*gcsclient.ClientProvider, string) {
	t.Helper()
	project := os.Getenv("CACHEW_GCS_TEST_PROJECT")
	if project == "" {
		t.Skip("CACHEW_GCS_TEST_PROJECT is required for live GCS integration tests")
	}
	provider := gcsclient.NewClientProvider(t.Context())
	client, err := provider.Client()
	assert.NoError(t, err)
	var suffix [16]byte
	_, err = rand.Read(suffix[:])
	assert.NoError(t, err)
	bucketName := "cachew-test-" + hex.EncodeToString(suffix[:])
	bucket := client.Bucket(bucketName)
	assert.NoError(t, bucket.Create(t.Context(), project, nil))
	t.Cleanup(func() {
		objectIterator := bucket.Objects(t.Context(), nil)
		for {
			attrs, err := objectIterator.Next()
			if err == iterator.Done {
				break
			}
			if err != nil {
				t.Logf("failed to list GCS test objects: %v", err)
				break
			}
			if err := bucket.Object(attrs.Name).Delete(t.Context()); err != nil {
				t.Logf("failed to delete GCS test object %s: %v", attrs.Name, err)
			}
		}
		if err := bucket.Delete(t.Context()); err != nil {
			t.Logf("failed to delete GCS test bucket: %v", err)
		}
		if err := provider.Close(); err != nil {
			t.Logf("failed to close GCS test client: %v", err)
		}
	})
	return provider, bucketName
}
