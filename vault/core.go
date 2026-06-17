// vault/core.go — Core Vault lifecycle, mount table management, and state reloading
package vault

import (
	"fmt"
	"log"
	"sync"
	"sync/atomic"
)

// BarrierStorage is a simplified persistent key-value store simulating Vault's barrier.
type BarrierStorage struct {
	mu sync.RWMutex
	m  map[string][]byte
}

// NewBarrierStorage creates a new barrier storage.
func NewBarrierStorage() *BarrierStorage {
	return &BarrierStorage{
		m: make(map[string][]byte),
	}
}

// Get retrieves a value from storage.
func (bs *BarrierStorage) Get(key string) ([]byte, bool) {
	bs.mu.RLock()
	defer bs.mu.RUnlock()
	v, ok := bs.m[key]
	if !ok {
		return nil, false
	}
	// Return a copy to avoid data races
	cpy := make([]byte, len(v))
	copy(cpy, v)
	return cpy, true
}

// Put stores a value in the barrier.
func (bs *BarrierStorage) Put(key string, value []byte) {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	cpy := make([]byte, len(value))
	copy(cpy, value)
	bs.m[key] = cpy
}

// Delete removes a key from storage.
func (bs *BarrierStorage) Delete(key string) {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	delete(bs.m, key)
}

// Snapshot returns a full copy of the storage state (simulates a Raft snapshot).
func (bs *BarrierStorage) Snapshot() map[string][]byte {
	bs.mu.RLock()
	defer bs.mu.RUnlock()
	snap := make(map[string][]byte, len(bs.m))
	for k, v := range bs.m {
		cpy := make([]byte, len(v))
		copy(cpy, v)
		snap[k] = cpy
	}
	return snap
}

// Restore overwrites storage with a snapshot (simulates Raft snapshot restore).
func (bs *BarrierStorage) Restore(snap map[string][]byte) {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	bs.m = make(map[string][]byte, len(snap))
	for k, v := range snap {
		cpy := make([]byte, len(v))
		copy(cpy, v)
		bs.m[k] = cpy
	}
}

const mountTableStorageKey = "core/mount-table"

// Core represents the Vault core, managing mount tables and lifecycle.
type Core struct {
	// Barrier is the persistent storage backend.
	Barrier *BarrierStorage

	// MountTable is the in-memory mount table.
	MountTable *MountTable

	// Router dispatches requests to mounts.
	Router *Router

	// standby indicates whether this node is a standby.
	standby int32

	// reloadCh signals standby nodes that state has changed.
	reloadCh chan struct{}

	mu sync.Mutex
}

// NewCore creates a new Vault core.
func NewCore() *Core {
	return &Core{
		Barrier:    NewBarrierStorage(),
		MountTable: NewMountTable(),
		Router:     NewRouter(),
		reloadCh:   make(chan struct{}, 1),
	}
}

// IsStandby returns true if this node is a standby node.
func (c *Core) IsStandby() bool {
	return atomic.LoadInt32(&c.standby) == 1
}

// SetStandby sets the standby status.
func (c *Core) SetStandby(s bool) {
	v := int32(0)
	if s {
		v = 1
	}
	atomic.StoreInt32(&c.standby, v)
}

// ReloadCh returns the channel that signals state reloads to standbys.
func (c *Core) ReloadCh() <-chan struct{} {
	return c.reloadCh
}

// SetupMounts is the public wrapper around setupMounts.
// It reads the mount table from the barrier and rebuilds the
// in-memory mount table and accessor index.
func (c *Core) SetupMounts() error {
	return c.setupMounts()
}

// setupMounts reads the mount table from the barrier and rebuilds the
// in-memory mount table and accessor index. This is called during
// initialization (post-unseal) and after Raft snapshot restore.
func (c *Core) setupMounts() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	data, ok := c.Barrier.Get(mountTableStorageKey)
	if !ok {
		// No mount table in storage yet — start with empty tables.
		c.MountTable.ReplaceAll(nil)
		c.Router.Flush()
		log.Println("[core] No mount table in barrier, initialized empty")
		return nil
	}

	mt, err := DeserializeMountTable(data)
	if err != nil {
		return fmt.Errorf("failed to deserialize mount table: %w", err)
	}

	// Replace in-place instead of pointer swap to avoid data races.
	c.MountTable.ReplaceAll(mt.ListMounts())

	// Rebuild the router from the mount table.
	if err := c.Router.Rebuild(c.MountTable); err != nil {
		return fmt.Errorf("failed to rebuild router: %w", err)
	}

	log.Printf("[core] Successfully reloaded %d mount entries from barrier", c.MountTable.AccessorIndexSize())
	return nil
}

// persistMountTable saves the current mount table to the barrier storage.
func (c *Core) persistMountTable() error {
	data, err := c.MountTable.Serialize()
	if err != nil {
		return fmt.Errorf("failed to serialize mount table: %w", err)
	}
	c.Barrier.Put(mountTableStorageKey, data)
	return nil
}

// EnableAuth enables an auth mount and persists the mount table.
func (c *Core) EnableAuth(path, authType string) (*MountEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry := &MountEntry{
		Path:      path,
		Type:      authType,
		MountType: MountTypeAuth,
		Accessor:  fmt.Sprintf("auth_%s_%s", authType, path),
	}

	if err := c.MountTable.AddMount(entry); err != nil {
		return nil, err
	}
	if err := c.Router.Mount(entry); err != nil {
		return nil, err
	}
	if err := c.persistMountTable(); err != nil {
		return nil, err
	}

	log.Printf("[core] Enabled auth mount: path=%s type=%s accessor=%s", path, authType, entry.Accessor)
	return entry, nil
}

// DisableAuth disables an auth mount and persists the mount table.
func (c *Core) DisableAuth(path string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.MountTable.RemoveMount(path); err != nil {
		return err
	}
	if err := c.Router.Unmount(path); err != nil {
		return err
	}
	if err := c.persistMountTable(); err != nil {
		return err
	}

	log.Printf("[core] Disabled auth mount: path=%s", path)
	return nil
}

// LookupAccessor looks up a mount entry by accessor ID.
// This is the operation that was broken before the fix — it would fail
// after a Raft snapshot restore because the in-memory accessor index
// was not rebuilt.
func (c *Core) LookupAccessor(accessor string) (*MountEntry, bool) {
	return c.MountTable.GetMountByAccessor(accessor)
}

// notifyStandbys sends a reload signal to standby nodes so they
// invalidate their caches.
func (c *Core) notifyStandbys() {
	select {
	case c.reloadCh <- struct{}{}:
	default:
	}
}

// InvalidateCache is called by standby nodes to flush their local state
// when notified of a state change.
func (c *Core) InvalidateCache() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.Router.Flush()
	log.Println("[core] Standby cache invalidated — router flushed")
}
