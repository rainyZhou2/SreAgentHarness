package cpsql

import (
	"encoding/json"
	"fmt"
)

const SecurityNotificationChannel = "harness_security_revocation"

type SecurityNotification struct {
	TenantID string `json:"tenant_id"`
	Scope    string `json:"scope"`
	ScopeID  string `json:"scope_id"`
	Version  int64  `json:"version"`
}

func ValidSecurityScope(scope string) bool {
	switch scope {
	case "tenant", "subject", "work", "run":
		return true
	default:
		return false
	}
}

func securityNotificationPayload(event SecurityNotification) (string, error) {
	if event.TenantID == "" || event.ScopeID == "" || event.Version <= 0 || !ValidSecurityScope(event.Scope) {
		return "", fmt.Errorf("invalid security notification")
	}
	encoded, err := json.Marshal(event)
	return string(encoded), err
}
