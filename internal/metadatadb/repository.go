package metadatadb

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"

	"github.com/alecthomas/errors"

	"github.com/block/cachew/internal/logging"
	"github.com/block/cachew/internal/objectstore"
)

const repositoryMetadataPrefix = ".metadata"

type repositoryBackendConfig struct {
	lockTTL      time.Duration
	syncInterval time.Duration
}

type repositoryBackend struct {
	repository objectstore.Repository
	config     repositoryBackendConfig
	mu         sync.Mutex
	namespaces map[string]*repositoryNamespace
	ctx        context.Context
	cancel     context.CancelFunc
}

var _ Backend = (*repositoryBackend)(nil)

func newRepositoryBackend(
	ctx context.Context,
	repository objectstore.Repository,
	config repositoryBackendConfig,
) *repositoryBackend {
	ctx, cancel := context.WithCancel(ctx)
	return &repositoryBackend{
		repository: repository,
		config:     config,
		namespaces: make(map[string]*repositoryNamespace),
		ctx:        ctx,
		cancel:     cancel,
	}
}

func (b *repositoryBackend) namespace(name string) *repositoryNamespace {
	b.mu.Lock()
	defer b.mu.Unlock()
	if namespace, ok := b.namespaces[name]; ok {
		return namespace
	}
	namespace := &repositoryNamespace{
		backend: b,
		name:    name,
		state:   make(map[string]any),
		done:    make(chan struct{}),
	}
	go namespace.syncLoop()
	b.namespaces[name] = namespace
	return namespace
}

func (b *repositoryBackend) Apply(_ context.Context, namespace string, ops ...Op) error {
	state := b.namespace(namespace)
	state.mu.Lock()
	defer state.mu.Unlock()
	for _, op := range ops {
		applyOp(state.state, op)
	}
	state.pending = append(state.pending, ops...)
	return nil
}

func (b *repositoryBackend) Query(_ context.Context, namespace string, query ReadOp, target any) error {
	state := b.namespace(namespace)
	state.mu.RLock()
	defer state.mu.RUnlock()
	return jsonUnmarshalInto(queryState(state.state, query), target)
}

func (b *repositoryBackend) Flush(ctx context.Context, namespace string) error {
	return b.namespace(namespace).doSync(ctx)
}

func (b *repositoryBackend) Close(_ context.Context) error {
	b.cancel()
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, namespace := range b.namespaces {
		<-namespace.done
	}
	return nil
}

func (b *repositoryBackend) stateKey(namespace string) string {
	return repositoryMetadataPrefix + "/" + namespace + ".json"
}

func (b *repositoryBackend) lockKey(namespace string) string {
	return repositoryMetadataPrefix + "/" + namespace + ".lock"
}

func (b *repositoryBackend) load(ctx context.Context, namespace string) (json.RawMessage, objectstore.Version, error) {
	key := b.stateKey(namespace)
	object, err := b.repository.Stat(ctx, key)
	if errors.Is(err, objectstore.ErrNotFound) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", errors.Wrap(err, "stat object")
	}
	reader, err := b.repository.Get(ctx, key, objectstore.GetOptions{Version: object.Version})
	if err != nil {
		return nil, "", errors.Wrap(err, "get object")
	}
	data, readErr := io.ReadAll(reader)
	if err := errors.Join(readErr, reader.Close()); err != nil {
		return nil, "", errors.Wrap(err, "read object")
	}
	return data, object.Version, nil
}

func (b *repositoryBackend) store(
	ctx context.Context,
	namespace string,
	data json.RawMessage,
	version objectstore.Version,
) error {
	options := objectstore.PutOptions{ContentType: "application/json", IfVersion: version}
	if version == "" {
		options.IfNotExists = true
	}
	err := b.repository.Put(ctx, b.stateKey(namespace), bytes.NewReader(data), int64(len(data)), options)
	if errors.Is(err, objectstore.ErrPreconditionFailed) {
		return errInvalidToken
	}
	return errors.Wrap(err, "put object")
}

func (b *repositoryBackend) lockNamespace(ctx context.Context, namespace string) error {
	key := b.lockKey(namespace)
	for {
		data := []byte("locked")
		err := b.repository.Put(ctx, key, bytes.NewReader(data), int64(len(data)), objectstore.PutOptions{
			ExpiresAt:   time.Now().Add(b.config.lockTTL),
			IfNotExists: true,
		})
		if err == nil {
			return nil
		}
		if !errors.Is(err, objectstore.ErrPreconditionFailed) {
			return errors.Wrap(err, "acquire lock")
		}
		if err := b.tryExpireStaleLock(ctx, key); err != nil {
			logging.FromContext(ctx).WarnContext(ctx, "stale lock check failed", "key", key, "error", err)
		} else {
			continue
		}
		select {
		case <-ctx.Done():
			return errors.WithStack(ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (b *repositoryBackend) unlockNamespace(ctx context.Context, namespace string) error {
	return errors.Wrap(b.repository.Delete(ctx, b.lockKey(namespace)), "remove lock")
}

func (b *repositoryBackend) tryExpireStaleLock(ctx context.Context, key string) error {
	object, err := b.repository.Stat(ctx, key)
	if err != nil {
		return errors.Wrap(err, "stat lock")
	}
	if object.ExpiresAt.IsZero() || time.Now().Before(object.ExpiresAt) {
		return errors.New("lock not expired")
	}
	return errors.Wrap(b.repository.Delete(ctx, key), "remove stale lock")
}

type repositoryNamespace struct {
	backend *repositoryBackend
	name    string
	mu      sync.RWMutex
	state   map[string]any
	pending []Op
	syncMu  sync.Mutex
	done    chan struct{}
}

const maxTokenRetries = 3

func (n *repositoryNamespace) doSync(ctx context.Context) error {
	n.syncMu.Lock()
	defer n.syncMu.Unlock()
	n.mu.Lock()
	pending := n.pending
	n.pending = nil
	n.mu.Unlock()

	if len(pending) > 0 {
		if err := n.backend.lockNamespace(ctx, n.name); err != nil {
			n.restorePending(pending)
			return errors.Wrap(err, "lock namespace")
		}
		defer func() {
			if err := n.backend.unlockNamespace(ctx, n.name); err != nil {
				logging.FromContext(ctx).WarnContext(ctx, "unlock failed", "namespace", n.name, "error", err)
			}
		}()
	}

	remote, err := n.loadReplayStore(ctx, pending)
	if err != nil {
		n.restorePending(pending)
		return err
	}
	n.mu.Lock()
	n.state = remote
	for _, op := range n.pending {
		applyOp(n.state, op)
	}
	n.mu.Unlock()
	return nil
}

func (n *repositoryNamespace) loadReplayStore(ctx context.Context, pending []Op) (map[string]any, error) {
	for range maxTokenRetries {
		remote, err := n.tryLoadReplayStore(ctx, pending)
		if errors.Is(err, errInvalidToken) {
			continue
		}
		return remote, err
	}
	return nil, errors.New("max token retries exceeded")
}

func (n *repositoryNamespace) tryLoadReplayStore(ctx context.Context, pending []Op) (map[string]any, error) {
	data, version, err := n.backend.load(ctx, n.name)
	if err != nil {
		return nil, errors.Wrap(err, "load namespace")
	}
	remote := make(map[string]any)
	if data != nil {
		if err := json.Unmarshal(data, &remote); err != nil {
			return nil, errors.Wrap(err, "unmarshal state")
		}
	}
	for _, op := range pending {
		applyOp(remote, op)
	}
	if len(pending) > 0 {
		merged, err := json.Marshal(remote)
		if err != nil {
			return nil, errors.Wrap(err, "marshal state")
		}
		if err := n.backend.store(ctx, n.name, merged, version); err != nil {
			return nil, errors.Wrap(err, "store namespace")
		}
	}
	return remote, nil
}

func (n *repositoryNamespace) restorePending(ops []Op) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.pending = append(ops, n.pending...)
}

func (n *repositoryNamespace) syncLoop() {
	defer close(n.done)
	ctx := n.backend.ctx
	logger := logging.FromContext(ctx).With("namespace", n.name)
	ticker := time.NewTicker(n.backend.config.syncInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := n.doSync(ctx); err != nil {
				logger.WarnContext(ctx, "sync failed", "error", err)
			}
		}
	}
}
