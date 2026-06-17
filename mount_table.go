package main

import (
	"sync"
)

type MountTable struct {
	mu       sync.RWMutex
	mounts   map[string]*Mount
}

func NewMountTable() *MountTable {
	return &MountTable{
		mounts: make(map[string]*Mount),
	}
}

func (m *MountTable) Reload() error {
	// Replace with actual mount table reload implementation
	return nil
}

func (m *MountTable) GetMount(path string) *Mount {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return m.mounts[path]
}

type Mount struct{}
