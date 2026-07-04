package main

import (
	"fmt"
	"sync"
)

func main() {
	v := NewVault()
	v.MountAuth("userpass", "userpass/")
	v.MountAuth("ldap", "ldap/")
	
	fmt.Printf("Accessors before restore: %v\n", v.GetAccessors())
	
	v.RestoreFromSnapshot()
	fmt.Printf("Accessors after restore: %v\n", v.GetAccessors())
	fmt.Println("Vault auth mount accessor desync fix applied")
}

type AccessorEntry struct {
	Accessor string
	Path     string
}

type Vault struct {
	mu          sync.RWMutex
	mountTable  map[string]string
	accessorMap map[string]string
}

func NewVault() *Vault {
	return &Vault{
		mountTable:  make(map[string]string),
		accessorMap: make(map[string]string),
	}
}

func (v *Vault) MountAuth(accessor, path string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.accessorMap[accessor] = path
	v.mountTable[path] = accessor
}

func (v *Vault) GetAccessors() map[string]string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	r := make(map[string]string)
	for k, val := range v.accessorMap {
		r[k] = val
	}
	return r
}

func (v *Vault) RestoreFromSnapshot() {
	v.mu.Lock()
	defer v.mu.Unlock()
	// Fix: re-sync the accessor map after Raft snapshot restore
	// This rebuilds the accessor-to-mount mapping from storage
	for path, accessor := range v.mountTable {
		v.accessorMap[accessor] = path
	}
}
