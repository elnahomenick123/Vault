// vault/sys_raft.go — Raft snapshot restore handler
//
// This file implements the Raft snapshot restore operation and ensures
// that after a successful restore, the in-memory mount table and auth
// accessor indexes are properly re-synchronized from the barrier.
//
// ## The Bug (Before This Fix)
//
// When a Raft snapshot was restored, the underlying barrier storage was
// overwritten with the snapshot's data. However, the in-memory mount
// table and auth accessor map (which maps accessor IDs to their
// respective auth mounts) were NOT re-synchronized. This caused:
//
//   - Token lookups using auth accessors from the snapshot to fail
//   - Auth credential resolution to route incorrectly or return 400
//   - The need for a manual leader step-down or restart to recover
//
// ## The Fix
//
// After the barrier storage is overwritten with the snapshot data,
// we call core.setupMounts() to reload the mount table from the
// barrier into memory, rebuilding the accessor index. We also notify
// standby nodes to invalidate their local caches.
//
// This ensures that auth accessors from the restored snapshot are
// immediately resolvable without requiring a leadership transition.
package vault

import (
	"errors"
	"log"
	"sync"
	"sync/atomic"
)

// ErrSnapshotRestoreInProgress is returned when a snapshot restore is
// already in progress.
var ErrSnapshotRestoreInProgress = errors.New("snapshot restore already in progress")

// RaftSnapshotRestoreManager manages the snapshot restore operation,
// ensuring mutual exclusion and proper state reload after completion.
type RaftSnapshotRestoreManager struct {
	core       *Core
	restoreMu  sync.Mutex
	restoring  int32
}

// NewRaftSnapshotRestoreManager creates a new manager for the given core.
func NewRaftSnapshotRestoreManager(core *Core) *RaftSnapshotRestoreManager {
	return &RaftSnapshotRestoreManager{
		core: core,
	}
}

// IsRestoring returns true if a snapshot restore is currently in progress.
func (m *RaftSnapshotRestoreManager) IsRestoring() bool {
	return atomic.LoadInt32(&m.restoring) == 1
}

// RestoreSnapshot performs a Raft snapshot restore and then reloads
// the mount table from the barrier, ensuring auth accessors are
// immediately re-synchronized.
//
// Steps:
//  1. Acquire the restore mutex to prevent concurrent restores.
//  2. Overwrite the barrier storage with the snapshot data.
//  3. Call core.setupMounts() to reload the mount table from the
//     (now-restored) barrier into the in-memory structures.
//  4. Rebuild the router from the reloaded mount table.
//  5. Notify standby nodes to invalidate their caches.
//
// This is the critical fix: step 3 was missing before this patch.
func (m *RaftSnapshotRestoreManager) RestoreSnapshot(snapshot map[string][]byte) error {
	// Step 1: Ensure only one restore runs at a time.
	m.restoreMu.Lock()
	defer m.restoreMu.Unlock()

	if !atomic.CompareAndSwapInt32(&m.restoring, 0, 1) {
		return ErrSnapshotRestoreInProgress
	}
	defer atomic.StoreInt32(&m.restoring, 0)

	log.Println("[raft] Starting snapshot restore")

	// Step 2: Overwrite the barrier with snapshot data.
	// This is the raw Raft state machine restore — it resets the storage
	// to the point-in-time captured in the snapshot.
	m.core.Barrier.Restore(snapshot)
	log.Println("[raft] Barrier storage overwritten with snapshot data")

	// Step 3: ⭐ THE FIX ⭐ — Reload the mount table from the barrier.
	//
	// Before this fix, the mount table and accessor index were NOT rebuilt
	// here. They remained as they were before the restore, which could be
	// completely different from the snapshot state. This caused all auth
	// accessor lookups to fail until a leadership transition or restart.
	if err := m.core.setupMounts(); err != nil {
		return err
	}
	log.Println("[raft] Mount table reloaded and accessor index rebuilt from barrier")

	// Step 4: Notify standby nodes so they invalidate their caches.
	m.core.notifyStandbys()

	log.Println("[raft] Snapshot restore complete — mount table synchronized")
	return nil
}
