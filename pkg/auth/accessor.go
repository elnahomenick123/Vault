package auth

import (
	"fmt"
	"log"
	"sync"
)

// AccessorManager synchronizes auth mount accessors after Raft snapshot restore.
type AccessorManager struct {
	mu        sync.RWMutex
	accessors map[string]string // accessorID -> mountPath
	mounts    map[string]string // mountPath -> accessorID
	hash      string            // state hash for desync detection
}

// NewAccessorManager creates a manager and initializes from storage.
func NewAccessorManager() *AccessorManager {
	return &AccessorManager{
		accessors: make(map[string]string),
		mounts:    make(map[string]string),
	}
}

// RegisterMount adds or updates an auth mount with its accessor.
func (am *AccessorManager) RegisterMount(path, accessorID string) {
	if path == "" || accessorID == "" {
		return
	}
	am.mu.Lock()
	defer am.mu.Unlock()
	am.accessors[accessorID] = path
	am.mounts[path] = accessorID
	log.Printf("auth: registered mount %s with accessor %s", path, accessorID[:8])
}

// LookupAccessor returns the mount path for a given accessor ID.
func (am *AccessorManager) LookupAccessor(accessorID string) (string, bool) {
	am.mu.RLock()
	defer am.mu.RUnlock()
	path, ok := am.accessors[accessorID]
	return path, ok
}

// AfterRestore re-synchronizes the in-memory accessor map from storage.
// This must be called after a Raft snapshot restore to fix desync.
func (am *AccessorManager) AfterRestore(storageMounts map[string]string) error {
	am.mu.Lock()
	defer am.mu.Unlock()

	// Detect desync by comparing state hashes
	storageHash := hashMap(storageMounts)
	if storageHash == am.hash {
		log.Println("auth: accessor map already in sync, skipping restore sync")
		return nil
	}

	// Rebuild from storage
	am.accessors = make(map[string]string, len(storageMounts))
	am.mounts = make(map[string]string, len(storageMounts))
	for path, accessorID := range storageMounts {
		am.accessors[accessorID] = path
		am.mounts[path] = accessorID
	}
	am.hash = storageHash

	log.Printf("auth: re-synced %d accessors after Raft restore", len(storageMounts))
	return nil
}

// VerifyIntegrity checks for inconsistencies between in-memory and storage state.
func (am *AccessorManager) VerifyIntegrity(storageMounts map[string]string) []string {
	am.mu.RLock()
	defer am.mu.RUnlock()

	var issues []string
	for path, accessorID := range storageMounts {
		if stored, ok := am.accessors[accessorID]; !ok || stored != path {
			issues = append(issues, fmt.Sprintf("mismatch: storage[%s]=%s, memory[%s]=%s",
				path, accessorID, path, stored))
		}
	}
	return issues
}

func hashMap(m map[string]string) string {
	h := 0
	for k, v := range m {
		h ^= hash(k + ":" + v)
	}
	return fmt.Sprintf("%x", h)
}

func hash(s string) int {
	h := 0
	for _, c := range s {
		h = h*31 + int(c)
	}
	return h
}
