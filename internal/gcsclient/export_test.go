package gcsclient

import "time"

// GCSChunkSizeForTest exposes upload chunk normalization to external tests.
func GCSChunkSizeForTest(size, configured int64) (int, error) {
	return gcsChunkSize(size, configured)
}

// ExtractExpiryForTest exposes GCS expiry metadata parsing to external tests.
func ExtractExpiryForTest(metadata map[string]string) (time.Time, error) {
	return extractExpiry(metadata)
}

// ExpiresMetadataKeyForTest returns the reserved GCS expiry metadata key.
func ExpiresMetadataKeyForTest() string {
	return expiresMetadataKey
}
