package main

import (
	"fmt"

	"github.com/elnahomenick123/Vault/pkg/auth"
)

func main() {
	fmt.Println("Vault Auth Mount Accessor - Raft Restore Fix")
	fmt.Println("====")

	am := auth.NewAccessorManager()
	am.RegisterMount("auth/ldap", "acc_ldap_001")
	am.RegisterMount("auth/oidc", "acc_oidc_001")

	fmt.Println("Before restore:")
	path, _ := am.LookupAccessor("acc_ldap_001")
	fmt.Printf("  ldap accessor -> %s\n", path)

	// Simulate Raft restore with different accessor IDs
	restored := map[string]string{
		"auth/ldap": "acc_ldap_new",
		"auth/token": "acc_token_new",
	}
	am.AfterRestore(restored)

	fmt.Println("After restore:")
	path2, ok2 := am.LookupAccessor("acc_token_new")
	fmt.Printf("  token accessor -> %s (ok=%v)\n", path2, ok2)

	issues := am.VerifyIntegrity(restored)
	if len(issues) > 0 {
		fmt.Printf("  Integrity issues: %d\n", len(issues))
	} else {
		fmt.Println("  All accessors in sync!")
	}
}
