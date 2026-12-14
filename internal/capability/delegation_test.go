package capability

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestScopedTokenMintAndVerifyRejectsWrongTenantExpiredAndWrongPurpose(t *testing.T) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	signer := TokenSigner{
		Issuer: "https://harness.internal",
		KeyID:  "k1",
		Signer: priv,
		MaxTTL: 5 * time.Minute,
	}
	tok, exp, err := signer.Mint(ScopedTokenRequest{
		TenantID: "tenant-a",
		Subject:  "oncall-alice",
		Audience: "k8s-prod",
		Purpose:  "action.execute",
		Target:   "deployment://prod/search",
		WorkID:   "w-1",
		ActionID: "act-1",
		TTL:      3 * time.Minute,
		Now:      now,
	})
	if err != nil || !exp.Equal(now.Add(3*time.Minute)) {
		t.Fatalf("mint failed: exp=%v err=%v", exp, err)
	}

	// Valid verification at now + 1m.
	claims, err := VerifyScopedToken(tok, &priv.PublicKey, signer.Issuer, "tenant-a", "k8s-prod", "action.execute", now.Add(time.Minute))
	if err != nil || claims["target_ref"] != "deployment://prod/search" {
		t.Fatalf("valid token rejected: claims=%v err=%v", claims, err)
	}

	// Wrong tenant -> refused.
	if _, err := VerifyScopedToken(tok, &priv.PublicKey, signer.Issuer, "tenant-b", "k8s-prod", "action.execute", now.Add(time.Minute)); err == nil {
		t.Fatal("wrong tenant must be refused")
	}
	// Wrong purpose -> refused.
	if _, err := VerifyScopedToken(tok, &priv.PublicKey, signer.Issuer, "tenant-a", "k8s-prod", "readonly.scrape", now.Add(time.Minute)); err == nil {
		t.Fatal("wrong purpose must be refused")
	}
	// Wrong audience -> refused.
	if _, err := VerifyScopedToken(tok, &priv.PublicKey, signer.Issuer, "tenant-a", "k8s-staging", "action.execute", now.Add(time.Minute)); err == nil {
		t.Fatal("wrong audience must be refused")
	}
	// Expired token -> refused.
	if _, err := VerifyScopedToken(tok, &priv.PublicKey, signer.Issuer, "tenant-a", "k8s-prod", "action.execute", now.Add(4*time.Minute)); err == nil {
		t.Fatal("expired token must be refused")
	}
	// Over-TTL mint -> refused.
	if _, _, err := signer.Mint(ScopedTokenRequest{
		TenantID: "tenant-a", Subject: "oncall-alice", Audience: "k8s-prod", Purpose: "action.execute", TTL: 10 * time.Minute, Now: now,
	}); err == nil {
		t.Fatal("over-TTL token mint must be refused")
	}
}

func TestKubernetesImpersonationScopedIdentityAndNoAdminFallback(t *testing.T) {
	var lastHeaders http.Header
	client, err := NewClient(HTTPConfig{
		URL:         "https://kube.internal",
		Token:       "transport-sa-token",
		BoundTenant: "tenant-a",
		Impersonate: &ImpersonationConfig{
			Enabled:               true,
			DefaultServiceSubject: "alert-collector",
		},
		HTTP: &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			lastHeaders = r.Header.Clone()
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
		})},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Unattributed write without Delegation MUST be refused (no global admin fallback).
	if err := client.Do(context.Background(), Request{Method: http.MethodPatch, Path: "/apis/apps/v1/namespaces/prod/deployments/search", Body: map[string]any{}}, nil); err == nil {
		t.Fatal("write without delegated identity must be refused")
	}

	// 2. Background read without interactive user falls back only to restricted service identity (read-only).
	if err := client.Get(context.Background(), "/api/v1/nodes", nil, nil); err != nil {
		t.Fatalf("background service read failed: %v", err)
	}
	if got := lastHeaders.Get("Impersonate-User"); got != "harness:tenant-a:alert-collector" {
		t.Fatalf("expected restricted service impersonation, got %q", got)
	}
	if got := lastHeaders.Get("Impersonate-Group"); got != "harness:tenant:tenant-a" {
		t.Fatalf("expected tenant group impersonation, got %q", got)
	}

	// 3. Cross-tenant delegation context MUST be refused before sending.
	wrongTenantCtx := WithDelegation(context.Background(), Delegation{
		TenantID: "tenant-b", Subject: "mallory", Purpose: "action.execute",
	})
	if err := client.Do(wrongTenantCtx, Request{Method: http.MethodPatch, Path: "/apis/apps/v1/namespaces/prod/deployments/search"}, nil); err == nil {
		t.Fatal("wrong tenant delegation must be refused")
	}

	// 4. Privileged system:masters group injection MUST be refused.
	escCtx := WithDelegation(context.Background(), Delegation{
		TenantID: "tenant-a", Subject: "alice", Groups: []string{"system:masters"},
	})
	if err := client.Get(escCtx, "/api/v1/nodes", nil, nil); err == nil {
		t.Fatal("system:masters impersonation escalation must be refused")
	}

	// 5. Valid tenant-scoped operator write injects Impersonate-User/Group/Extra headers.
	validCtx := WithDelegation(context.Background(), Delegation{
		TenantID: "tenant-a",
		Subject:  "oncall-alice",
		Purpose:  "action.execute",
		WorkID:   "work-42",
		ActionID: "act-99",
	})
	if err := client.Do(validCtx, Request{Method: http.MethodPatch, Path: "/apis/apps/v1/namespaces/prod/deployments/search", Body: map[string]any{}}, nil); err != nil {
		t.Fatalf("valid delegated write failed: %v", err)
	}
	if lastHeaders.Get("Impersonate-User") != "harness:tenant-a:oncall-alice" ||
		lastHeaders.Get("Impersonate-Extra-Harness-Work") != "work-42" ||
		lastHeaders.Get("Impersonate-Extra-Harness-Action") != "act-99" {
		t.Fatalf("unexpected impersonation headers: %+v", lastHeaders)
	}
}
