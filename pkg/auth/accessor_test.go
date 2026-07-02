package auth

import (
	"testing"
)

func TestRegisterAndLookup(t *testing.T) {
	am := NewAccessorManager()
	am.RegisterMount("auth/ldap", "acc_abc123")
	path, ok := am.LookupAccessor("acc_abc123")
	if !ok || path != "auth/ldap" {
		t.Fatalf("expected auth/ldap, got %s (ok=%v)", path, ok)
	}
}

func TestAfterRestoreSync(t *testing.T) {
	am := NewAccessorManager()
	am.RegisterMount("auth/ldap", "acc_old")

	storage := map[string]string{
		"auth/ldap":    "acc_new",
		"auth/oidc":    "acc_456",
	}

	if err := am.AfterRestore(storage); err != nil {
		t.Fatal(err)
	}

	path, ok := am.LookupAccessor("acc_456")
	if !ok || path != "auth/oidc" {
		t.Fatalf("expected auth/oidc, got %s", path)
	}

	// Old accessor should no longer exist
	if _, ok := am.LookupAccessor("acc_old"); ok {
		t.Fatal("old accessor should have been replaced")
	}
}

func TestVerifyIntegrity(t *testing.T) {
	am := NewAccessorManager()
	am.RegisterMount("auth/ldap", "acc_abc")

	storage := map[string]string{
		"auth/ldap": "acc_abc",
		"auth/oidc": "acc_new",
	}

	issues := am.VerifyIntegrity(storage)
	if len(issues) != 1 {
		t.Fatalf("expected 1 integrity issue (missing oidc), got %d: %v", len(issues), issues)
	}
}
