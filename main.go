// main.go — Demonstration of the auth mount accessor desynchronization fix
//
// This program demonstrates:
//  1. Enabling an auth mount
//  2. Taking a Raft snapshot
//  3. Disabling the auth mount (which removes the accessor from the in-memory table)
//  4. Restoring the Raft snapshot
//  5. Looking up the auth accessor — which now succeeds because the mount table
//     is reloaded from the barrier after the restore.
//
// Before the fix, step 5 would fail because the in-memory accessor index was
// not rebuilt after the snapshot restore.
package main

import (
	"fmt"
	"log"
	"vault-fix/vault"
)

func main() {
	fmt.Println("=== Auth Mount Accessor Desynchronization Fix Demo ===")
	fmt.Println()

	// --- Setup ---
	core := vault.NewCore()
	raftMgr := vault.NewRaftSnapshotRestoreManager(core)

	// Initialize mount table from barrier (first run — will be empty).
	if err := core.SetupMounts(); err != nil {
		log.Fatalf("Failed to setup mounts: %v", err)
	}

	// Step 1: Enable an auth mount.
	entry, err := core.EnableAuth("approle-test/", "approle")
	if err != nil {
		log.Fatalf("Failed to enable auth: %v", err)
	}
	fmt.Printf("✓ Enabled auth mount: path=%s accessor=%s\n", entry.Path, entry.Accessor)

	// Verify accessor lookup works.
	found, ok := core.LookupAccessor(entry.Accessor)
	if !ok {
		log.Fatal("FAIL: Accessor lookup failed immediately after enabling auth")
	}
	fmt.Printf("✓ Accessor lookup works: %s -> %s\n", entry.Accessor, found.Path)

	// Step 2: Take a Raft snapshot.
	snapshot := core.Barrier.Snapshot()
	fmt.Printf("✓ Raft snapshot taken (%d storage keys)\n", len(snapshot))

	// Step 3: Disable the auth mount (removes accessor from in-memory table).
	if err := core.DisableAuth("approle-test/"); err != nil {
		log.Fatalf("Failed to disable auth: %v", err)
	}
	fmt.Println("✓ Auth mount disabled — accessor removed from in-memory table")

	// Verify accessor lookup now fails (mount is gone).
	_, ok = core.LookupAccessor(entry.Accessor)
	if ok {
		log.Fatal("FAIL: Accessor should NOT be found after disabling auth")
	}
	fmt.Println("✓ Accessor correctly not found after disable (expected)")

	// Step 4: Restore the Raft snapshot.
	// ⭐ This is the critical test — before the fix, the accessor index
	// would remain empty after restore. Now setupMounts() is called
	// inside RestoreSnapshot(), which rebuilds it from the barrier.
	if err := raftMgr.RestoreSnapshot(snapshot); err != nil {
		log.Fatalf("Failed to restore snapshot: %v", err)
	}
	fmt.Println("✓ Raft snapshot restored — mount table reloaded from barrier")

	// Step 5: ⭐ Verify the accessor is immediately resolvable.
	// This was broken before the fix!
	found, ok = core.LookupAccessor(entry.Accessor)
	if !ok {
		log.Fatal("FAIL: Accessor lookup failed after snapshot restore — mount table was NOT reloaded")
	}
	fmt.Printf("✓ SUCCESS: Accessor immediately resolvable after restore: %s -> %s\n", entry.Accessor, found.Path)
	fmt.Printf("  (Mount type: %s, Auth type: %s)\n", found.MountType, found.Type)

	fmt.Println()
	fmt.Println("=== All checks passed — auth accessor desynchronization is FIXED ===")
}
