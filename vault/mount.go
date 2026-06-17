// vault/mount.go — Mount table and auth accessor management
package vault

import (
	"encoding/json"
	"fmt"
	"sync"
)

// MountType represents the type of mount (auth, secrets, etc.)
type MountType string

const (
	MountTypeAuth    MountType = "auth"
	MountTypeSecrets MountType = "secrets"
)

// MountEntry represents a single mount entry with its accessor.
type MountEntry struct {
	Path     string    `json:"path"`
	Type     string    `json:"type"`
	MountType MountType `json:"mount_type"`
	Accessor string    `json:"accessor"`
}

// MountTable holds the in-memory mount table and accessor index.
type MountTable struct {
	mu sync.RWMutex

	// entries maps mount path -> MountEntry
	entries map[string]*MountEntry

	// accessorIndex maps accessor ID -> mount path for O(1) reverse lookup
	accessorIndex map[string]string
}

// NewMountTable creates a new empty mount table.
func NewMountTable() *MountTable {
	return &MountTable{
		entries:       make(map[string]*MountEntry),
		accessorIndex: make(map[string]string),
	}
}

// AddMount adds a mount entry and registers its accessor.
func (mt *MountTable) AddMount(entry *MountEntry) error {
	mt.mu.Lock()
	defer mt.mu.Unlock()

	if entry == nil {
		return fmt.Errorf("mount entry cannot be nil")
	}
	if entry.Path == "" {
		return fmt.Errorf("mount path cannot be empty")
	}

	mt.entries[entry.Path] = entry
	if entry.Accessor != "" {
		mt.accessorIndex[entry.Accessor] = entry.Path
	}
	return nil
}

// RemoveMount removes a mount entry and its accessor mapping.
func (mt *MountTable) RemoveMount(path string) error {
	mt.mu.Lock()
	defer mt.mu.Unlock()

	entry, ok := mt.entries[path]
	if !ok {
		return fmt.Errorf("mount not found at path: %s", path)
	}

	delete(mt.accessorIndex, entry.Accessor)
	delete(mt.entries, path)
	return nil
}

// GetMountByPath returns the mount entry for the given path.
func (mt *MountTable) GetMountByPath(path string) (*MountEntry, bool) {
	mt.mu.RLock()
	defer mt.mu.RUnlock()
	e, ok := mt.entries[path]
	return e, ok
}

// GetMountByAccessor returns the mount path and entry for the given accessor.
func (mt *MountTable) GetMountByAccessor(accessor string) (*MountEntry, bool) {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	path, ok := mt.accessorIndex[accessor]
	if !ok {
		return nil, false
	}
	e, ok := mt.entries[path]
	return e, ok
}

// ListMounts returns all mount entries as a slice.
func (mt *MountTable) ListMounts() []*MountEntry {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	result := make([]*MountEntry, 0, len(mt.entries))
	for _, e := range mt.entries {
		result = append(result, e)
	}
	return result
}

// AccessorIndexSize returns the number of entries in the accessor index.
func (mt *MountTable) AccessorIndexSize() int {
	mt.mu.RLock()
	defer mt.mu.RUnlock()
	return len(mt.accessorIndex)
}

// MountEntries serialized form for storage
type mountEntriesJSON struct {
	Entries []*MountEntry `json:"entries"`
}

// Serialize returns the JSON-serialized mount table for persistent storage.
func (mt *MountTable) Serialize() ([]byte, error) {
	mt.mu.RLock()
	defer mt.mu.RUnlock()

	entries := make([]*MountEntry, 0, len(mt.entries))
	for _, e := range mt.entries {
		entries = append(entries, e)
	}
	return json.Marshal(mountEntriesJSON{Entries: entries})
}

// DeserializeMountTable restores a mount table from serialized JSON.
func DeserializeMountTable(data []byte) (*MountTable, error) {
	var wrapper mountEntriesJSON
	if err := json.Unmarshal(data, &wrapper); err != nil {
		return nil, err
	}

	mt := NewMountTable()
	for _, e := range wrapper.Entries {
		if err := mt.AddMount(e); err != nil {
			return nil, fmt.Errorf("failed to add mount %s: %w", e.Path, err)
		}
	}
	return mt, nil
}

// ReplaceAll atomically replaces all entries in the mount table.
// This avoids the pointer-swap data race in setupMounts.
func (mt *MountTable) ReplaceAll(entries []*MountEntry) {
	mt.mu.Lock()
	defer mt.mu.Unlock()

	mt.entries = make(map[string]*MountEntry, len(entries))
	mt.accessorIndex = make(map[string]string, len(entries))

	for _, e := range entries {
		if e == nil || e.Path == "" {
			continue
		}
		mt.entries[e.Path] = e
		if e.Accessor != "" {
			mt.accessorIndex[e.Accessor] = e.Path
		}
	}
}
