// Package objectstoretest provides repository implementations and assertions for backend tests.
package objectstoretest

import (
	"bytes"
	"context"
	"io"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/objectstore"
)

// Memory is a concurrency-safe in-memory object repository.
type Memory struct {
	mu         sync.RWMutex
	objects    map[string]memoryObject
	generation uint64
}

type memoryObject struct {
	data       []byte
	metadata   map[string]string
	expiresAt  time.Time
	modifiedAt time.Time
	version    objectstore.Version
}

var _ objectstore.Repository = (*Memory)(nil)

// NewMemory creates an empty in-memory repository.
func NewMemory() *Memory {
	return &Memory{objects: make(map[string]memoryObject)}
}

func (m *Memory) String() string {
	return "memory:objectstore"
}

func (m *Memory) Stat(ctx context.Context, key string) (objectstore.Object, error) {
	if err := ctx.Err(); err != nil {
		return objectstore.Object{}, errors.WithStack(err)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	object, ok := m.objects[key]
	if !ok {
		return objectstore.Object{}, objectstore.ErrNotFound
	}
	return objectstore.Object{
		Size:         int64(len(object.data)),
		LastModified: object.modifiedAt,
		Version:      object.version,
		Metadata:     maps.Clone(object.metadata),
		ExpiresAt:    object.expiresAt,
	}, nil
}

func (m *Memory) Get(ctx context.Context, key string, options objectstore.GetOptions) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	object, ok := m.objects[key]
	if !ok {
		return nil, objectstore.ErrNotFound
	}
	if options.Version != "" && options.Version != object.version {
		return nil, objectstore.ErrPreconditionFailed
	}
	data := object.data
	if options.Range != nil {
		if options.Range.Offset < 0 || options.Range.Length <= 0 || options.Range.Offset+options.Range.Length > int64(len(data)) {
			return nil, errors.New("invalid object byte range")
		}
		data = data[options.Range.Offset : options.Range.Offset+options.Range.Length]
	}
	return io.NopCloser(bytes.NewReader(bytes.Clone(data))), nil
}

func (m *Memory) Put(
	ctx context.Context,
	key string,
	reader io.Reader,
	_ int64,
	options objectstore.PutOptions,
) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := options.Validate(); err != nil {
		return errors.Wrap(err, "validate put options")
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	current, exists := m.objects[key]
	if options.IfNotExists && exists {
		return objectstore.ErrPreconditionFailed
	}
	if options.IfVersion != "" && (!exists || current.version != options.IfVersion) {
		return objectstore.ErrPreconditionFailed
	}
	m.generation++
	m.objects[key] = memoryObject{
		data:       data,
		metadata:   maps.Clone(options.Metadata),
		expiresAt:  options.ExpiresAt,
		modifiedAt: time.Now(),
		version:    objectstore.Version(strconv.FormatUint(m.generation, 10)),
	}
	return nil
}

func (m *Memory) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}
