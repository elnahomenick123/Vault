// vault/router.go — Routing table for mount entries
package vault

import (
	"fmt"
	"strings"
	"sync"
)

// Router manages the routing of requests to the correct mount.
type Router struct {
	mu    sync.RWMutex
	roots map[string]*MountEntry
}

// NewRouter creates a new Router.
func NewRouter() *Router {
	return &Router{
		roots: make(map[string]*MountEntry),
	}
}

// Mount registers a mount entry in the router.
func (r *Router) Mount(entry *MountEntry) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if entry == nil {
		return fmt.Errorf("mount entry cannot be nil")
	}

	path := strings.TrimSuffix(entry.Path, "/")
	r.roots[path] = entry
	return nil
}

// Unmount removes a mount entry from the router.
func (r *Router) Unmount(path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	path = strings.TrimSuffix(path, "/")
	if _, ok := r.roots[path]; !ok {
		return fmt.Errorf("mount not found at path: %s", path)
	}
	delete(r.roots, path)
	return nil
}

// Lookup finds the mount entry for a given request path.
func (r *Router) Lookup(path string) (*MountEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	path = strings.TrimSuffix(path, "/")
	entry, ok := r.roots[path]
	return entry, ok
}

// Flush clears all routes (used on standby cache invalidation).
func (r *Router) Flush() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.roots = make(map[string]*MountEntry)
}

// Rebuild replaces all routes from a mount table.
func (r *Router) Rebuild(mt *MountTable) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.roots = make(map[string]*MountEntry)
	for _, entry := range mt.ListMounts() {
		path := strings.TrimSuffix(entry.Path, "/")
		r.roots[path] = entry
	}
	return nil
}

// MountCount returns the number of registered mount entries.
func (r *Router) MountCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.roots)
}
