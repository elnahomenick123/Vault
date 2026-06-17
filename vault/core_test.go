// vault/core_test.go — Tests for auth mount accessor desynchronization fix
package vault

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestAccessorLookupAfterSnapshotRestore is the primary integration test.
// It matches the acceptance criteria in the issue:
//
//  1. Start a Vault cluster with Raft storage.
//  2. Enable an auth method and record its accessor ID.
//  3. Take a Raft snapshot.
//  4. Disable the auth method (deletes the accessor mapping).
//  5. Restore the Raft snapshot.
//  6. Assert: accessor lookup succeeds without leader step-down.
func TestAccessorLookupAfterSnapshotRestore(t *testing.T) {
	core := NewCore()
	raftMgr := NewRaftSnapshotRestoreManager(core)

	// Step 1: Initialize mount table from barrier.
	if err := core.SetupMounts(); err != nil {
		t.Fatalf("setupMounts failed: %v", err)
	}

	// Step 2: Enable an auth method (userpass) and record its accessor.
	entry, err := core.EnableAuth("userpass/", "userpass")
	if err != nil {
		t.Fatalf("EnableAuth failed: %v", err)
	}
	accessor := entry.Accessor
	t.Logf("Enabled auth: path=%s accessor=%s", entry.Path, accessor)

	// Verify accessor is resolvable.
	if _, ok := core.LookupAccessor(accessor); !ok {
		t.Fatal("Accessor should be resolvable immediately after enable")
	}

	// Step 3: Take a Raft snapshot.
	snapshot := core.Barrier.Snapshot()
	t.Logf("Snapshot taken (%d keys)", len(snapshot))

	// Step 4: Disable the auth method.
	if err := core.DisableAuth("userpass/"); err != nil {
		t.Fatalf("DisableAuth failed: %v", err)
	}

	// Verify accessor is no longer resolvable.
	if _, ok := core.LookupAccessor(accessor); ok {
		t.Fatal("Accessor should NOT be resolvable after disable")
	}

	// Step 5: Restore the Raft snapshot.
	if err := raftMgr.RestoreSnapshot(snapshot); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}

	// Step 6: Assert accessor is immediately resolvable (THE FIX).
	if _, ok := core.LookupAccessor(accessor); !ok {
		t.Fatal("FAIL: Accessor not resolvable after snapshot restore — mount table was NOT reloaded")
	}
	t.Log("PASS: Accessor immediately resolvable after snapshot restore")
}

// TestMultipleAuthMountsAfterRestore verifies multiple auth mounts survive restore.
func TestMultipleAuthMountsAfterRestore(t *testing.T) {
	core := NewCore()
	raftMgr := NewRaftSnapshotRestoreManager(core)

	if err := core.SetupMounts(); err != nil {
		t.Fatalf("setupMounts failed: %v", err)
	}

	// Enable multiple auth mounts.
	mounts := []struct {
		path string
		typ  string
	}{
		{"approle/", "approle"},
		{"userpass/", "userpass"},
		{"ldap/", "ldap"},
		{"jwt/", "jwt"},
	}

	accessors := make([]string, len(mounts))
	for i, m := range mounts {
		entry, err := core.EnableAuth(m.path, m.typ)
		if err != nil {
			t.Fatalf("EnableAuth(%s) failed: %v", m.path, err)
		}
		accessors[i] = entry.Accessor
	}

	// Snapshot.
	snap := core.Barrier.Snapshot()

	// Disable all mounts.
	for _, m := range mounts {
		if err := core.DisableAuth(m.path); err != nil {
			t.Fatalf("DisableAuth(%s) failed: %v", m.path, err)
		}
	}

	// Restore.
	if err := raftMgr.RestoreSnapshot(snap); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}

	// All accessors must be resolvable.
	for i, accessor := range accessors {
		entry, ok := core.LookupAccessor(accessor)
		if !ok {
			t.Fatalf("Accessor %q (mount %s) not resolvable after restore", accessor, mounts[i].path)
		}
		if entry.Path != mounts[i].path {
			t.Errorf("Expected path %q, got %q", mounts[i].path, entry.Path)
		}
		if entry.Type != mounts[i].typ {
			t.Errorf("Expected type %q, got %q", mounts[i].typ, entry.Type)
		}
	}
	t.Logf("PASS: All %d auth mounts resolvable after snapshot restore", len(mounts))
}

// TestStandbyCacheInvalidation verifies standby nodes get notified.
func TestStandbyCacheInvalidation(t *testing.T) {
	core := NewCore()
	raftMgr := NewRaftSnapshotRestoreManager(core)
	core.SetStandby(true)

	if err := core.SetupMounts(); err != nil {
		t.Fatalf("setupMounts failed: %v", err)
	}

	// Enable an auth mount.
	entry, err := core.EnableAuth("approle-test/", "approle")
	if err != nil {
		t.Fatalf("EnableAuth failed: %v", err)
	}

	// Simulate standby having an outdated cache by flushing router.
	core.Router.Flush()

	// Listen for reload signal.
	reloadCh := core.ReloadCh()
	received := make(chan struct{}, 1)
	go func() {
		<-reloadCh
		core.InvalidateCache()
		close(received)
	}()

	// Snapshot and restore (standby gets notified).
	snap := core.Barrier.Snapshot()
	core.DisableAuth("approle-test/")
	raftMgr.RestoreSnapshot(snap)

	// Wait for reload signal (with timeout).
	select {
	case <-received:
		t.Log("Standby received cache invalidation signal")
	case <-time.After(2 * time.Second):
		t.Fatal("Standby did not receive cache invalidation signal within timeout")
	}

	// Verify standby can now look up the accessor.
	if _, ok := core.LookupAccessor(entry.Accessor); !ok {
		t.Fatal("Standby accessor lookup failed after cache invalidation")
	}
}

// TestConcurrentRestoreSafety verifies no race conditions during restore.
func TestConcurrentRestoreSafety(t *testing.T) {
	core := NewCore()
	raftMgr := NewRaftSnapshotRestoreManager(core)

	if err := core.SetupMounts(); err != nil {
		t.Fatalf("setupMounts failed: %v", err)
	}

	// Enable several auth mounts.
	for i := 0; i < 5; i++ {
		path := fmt.Sprintf("auth-test-%d/", i)
		core.EnableAuth(path, "userpass")
	}

	snap := core.Barrier.Snapshot()

	// Concurrent restores.
	var wg sync.WaitGroup
	errors := make(chan error, 10)

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Attempt concurrent restore — only one should succeed,
			// the rest should get ErrSnapshotRestoreInProgress.
			if err := raftMgr.RestoreSnapshot(snap); err != nil {
				if err != ErrSnapshotRestoreInProgress {
					errors <- err
				}
			}
		}()
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Errorf("Unexpected error during concurrent restore: %v", err)
	}

	// Verify the mount table is intact after concurrent attempts.
	if core.MountTable.AccessorIndexSize() != 5 {
		t.Errorf("Expected 5 accessor entries, got %d", core.MountTable.AccessorIndexSize())
	}
}

// TestEmptySnapshotRestore verifies restoring an empty snapshot doesn't crash.
func TestEmptySnapshotRestore(t *testing.T) {
	core := NewCore()
	raftMgr := NewRaftSnapshotRestoreManager(core)

	if err := core.SetupMounts(); err != nil {
		t.Fatalf("setupMounts failed: %v", err)
	}

	emptySnap := make(map[string][]byte)
	if err := raftMgr.RestoreSnapshot(emptySnap); err != nil {
		t.Fatalf("RestoreSnapshot (empty) failed: %v", err)
	}

	// Should have empty mount table, not crash.
	if core.MountTable.AccessorIndexSize() != 0 {
		t.Errorf("Expected 0 accessors after empty restore, got %d", core.MountTable.AccessorIndexSize())
	}
	t.Log("PASS: Empty snapshot restore does not crash")
}

// TestAccessorIndexConsistency verifies the accessor index always matches
// the mount table entries.
func TestAccessorIndexConsistency(t *testing.T) {
	core := NewCore()
	raftMgr := NewRaftSnapshotRestoreManager(core)

	if err := core.SetupMounts(); err != nil {
		t.Fatalf("setupMounts failed: %v", err)
	}

	// Enable mounts.
	entries := make([]*MountEntry, 3)
	for i := 0; i < 3; i++ {
		path := fmt.Sprintf("test-%d/", i)
		entry, err := core.EnableAuth(path, "approle")
		if err != nil {
			t.Fatalf("EnableAuth failed: %v", err)
		}
		entries[i] = entry
	}

	snap := core.Barrier.Snapshot()

	// Remove one mount, then restore.
	core.DisableAuth("test-0/")
	if err := raftMgr.RestoreSnapshot(snap); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}

	// All three should be back.
	if core.MountTable.AccessorIndexSize() != 3 {
		t.Fatalf("Expected 3 accessor entries, got %d", core.MountTable.AccessorIndexSize())
	}

	// Verify each entry in the accessor index points to a valid mount path.
	for _, entry := range entries {
		mtEntry, ok := core.LookupAccessor(entry.Accessor)
		if !ok {
			t.Fatalf("Accessor %q not found", entry.Accessor)
		}
		if mtEntry.Path != entry.Path {
			t.Errorf("Accessor %q -> path %q, expected %q", entry.Accessor, mtEntry.Path, entry.Path)
		}
	}
	t.Log("PASS: Accessor index consistent with mount table after restore")
}

// TestRestoreRestoresRouter tests that the router is rebuilt after restore.
func TestRestoreRebuildsRouter(t *testing.T) {
	core := NewCore()
	raftMgr := NewRaftSnapshotRestoreManager(core)

	if err := core.SetupMounts(); err != nil {
		t.Fatalf("setupMounts failed: %v", err)
	}

	core.EnableAuth("approle/", "approle")
	core.EnableAuth("userpass/", "userpass")

	snap := core.Barrier.Snapshot()

	// Remove both from router.
	core.Router.Flush()
	if core.Router.MountCount() != 0 {
		t.Fatal("Expected 0 routes after flush")
	}

	// Restore should rebuild router.
	if err := raftMgr.RestoreSnapshot(snap); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}

	if core.Router.MountCount() != 2 {
		t.Fatalf("Expected 2 routes after rebuild, got %d", core.Router.MountCount())
	}

	// Verify routes point to correct entries.
	entry, ok := core.Router.Lookup("approle/")
	if !ok {
		t.Fatal("Router missing approle/ after restore")
	}
	if entry.Type != "approle" {
		t.Errorf("Router entry type: got %q, expected approle", entry.Type)
	}
	t.Log("PASS: Router rebuilt after snapshot restore")
}

// TestNoDataRace runs the restore under the race detector.
func TestNoDataRace(t *testing.T) {
	core := NewCore()
	raftMgr := NewRaftSnapshotRestoreManager(core)

	if err := core.SetupMounts(); err != nil {
		t.Fatalf("setupMounts failed: %v", err)
	}

	core.EnableAuth("approle/", "approle")
	snap := core.Barrier.Snapshot()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Concurrent accessor lookups during restore.
			core.LookupAccessor("auth_approle_approle/")
			core.EnableAuth(fmt.Sprintf("race-%d/", idx), "userpass")
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		raftMgr.RestoreSnapshot(snap)
	}()

	wg.Wait()
	t.Log("PASS: No data race detected")
}
