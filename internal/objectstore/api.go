// Package objectstore defines the provider-neutral object repository used by remote backends.
package objectstore

import (
	"context"
	"io"
	"time"

	"github.com/alecthomas/errors"
)

// ErrNotFound indicates that an object does not exist.
var ErrNotFound = errors.New("object not found")

// ErrPreconditionFailed indicates that an object mutation precondition was not satisfied.
var ErrPreconditionFailed = errors.New("object precondition failed")

// Version is an opaque provider-specific object revision identifier.
type Version string

// Object contains the provider-neutral attributes cachew consumes.
type Object struct {
	Size         int64
	LastModified time.Time
	Version      Version
	Metadata     map[string]string
	ExpiresAt    time.Time
}

// ByteRange identifies a byte range within an object.
type ByteRange struct {
	Offset int64
	Length int64
}

// GetOptions configures an object read.
type GetOptions struct {
	Range   *ByteRange
	Version Version
}

// PutOptions configures an object write.
type PutOptions struct {
	ContentType       string
	Metadata          map[string]string
	ExpiresAt         time.Time
	IfVersion         Version
	IfNotExists       bool
	ChunkSize         int64
	UploadConcurrency uint
	VerifyChecksum    bool
}

// Validate checks that write preconditions and tuning values are coherent.
func (o PutOptions) Validate() error {
	if o.IfVersion != "" && o.IfNotExists {
		return errors.New("if-version and if-not-exists are mutually exclusive")
	}
	if o.ChunkSize < 0 {
		return errors.New("chunk size must not be negative")
	}
	if o.UploadConcurrency > 1 && o.ChunkSize == 0 {
		return errors.New("chunk size must be positive for concurrent uploads")
	}
	return nil
}

// Repository is a bucket-scoped object store.
type Repository interface {
	String() string
	Stat(ctx context.Context, key string) (Object, error)
	Get(ctx context.Context, key string, options GetOptions) (io.ReadCloser, error)
	Put(ctx context.Context, key string, reader io.Reader, size int64, options PutOptions) error
	Delete(ctx context.Context, key string) error
}
