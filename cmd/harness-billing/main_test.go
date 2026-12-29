package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBillingCommandVerifiesBeforeOpeningDatabase(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name string, contents []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, contents, 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	t.Setenv("HARNESS_DATABASE_URL", "invalid-secret-dsn")
	t.Setenv("HARNESS_BILLING_PUBLIC_KEY", write("trusted.pem", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})))
	body := []byte("format,tenant_id,provider_id,attempt_id,request_digest,provider_request_id,price_rev,revision,currency,status,actual_micros\nharness-billing-v1,t,p,11111111-1111-1111-1111-111111111111," + strings.Repeat("a", 64) + ",r,v1,3,USD,CONFIRMED,10\n")
	args := []string{"-tenant", "t", "-provider", "p", "-file", write("bill.csv", body), "-signature", write("bill.sig", make([]byte, 64))}
	if err := run(t.Context(), args); err == nil || !strings.Contains(err.Error(), "signature") {
		t.Fatalf("missing signature validation: %v", err)
	}
	write("bill.sig", ed25519.Sign(key, body))
	if err := run(t.Context(), args); err == nil || !strings.Contains(err.Error(), "database") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("unsafe config error: %v", err)
	}
	t.Setenv("HARNESS_DATABASE_URL", "postgres://db.example/harness?sslmode=disable")
	if err := run(t.Context(), args); err == nil || !strings.Contains(err.Error(), "TLS") {
		t.Fatalf("unencrypted remote connection: %v", err)
	}
}
