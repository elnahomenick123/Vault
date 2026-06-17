package main

import (
	"sync"
)

type AuthAccessor struct {
	mu          sync.RWMutex
	authMounts  map[string]*AuthMount
}

func NewAuthAccessor() *AuthAccessor {
	return &AuthAccessor{
		authMounts: make(map[string]*AuthMount),
	}
}

func (a *AuthAccessor) RebuildIndexes() error {
	// Replace with actual auth accessor indexes rebuild implementation
	return nil
}

func (a *AuthAccessor) GetAuthMount(accessor string) *AuthMount {
	a.mu.RLock()
	defer a.mu.RUnlock()

	return a.authMounts[accessor]
}

type AuthMount struct{}
