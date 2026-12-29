//go:build s3_drill

package artifact

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestS3RecoveryDrill(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	store := func(env string) *S3 {
		t.Helper()
		host := os.Getenv(env)
		ip, _, err := net.SplitHostPort(host)
		if err != nil || ip != "127.0.0.1" {
			t.Fatalf("set %s to a private loopback server", env)
		}
		s, err := NewS3(S3Config{Endpoint: "http://" + host, Bucket: "recovery-" + uuid.NewString(), AccessKeyEnv: "S3_DRILL_ACCESS", SecretKeyEnv: "S3_DRILL_SECRET", SessionTokenEnv: "S3_DRILL_TOKEN", HTTP: &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}})
		if err != nil {
			t.Fatal(err)
		}
		resp, err := s.do(ctx, http.MethodPut, "", nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		drain(resp)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("create isolated bucket HTTP %d", resp.StatusCode)
		}
		return s
	}
	if os.Getenv("S3_DRILL_SOURCE") == os.Getenv("S3_DRILL_DESTINATION") {
		t.Fatal("requires two separate disposable servers")
	}
	src, backup := store("S3_DRILL_SOURCE"), store("S3_DRILL_DESTINATION")
	const tenant = "ops"
	ref, h, err := src.Put(ctx, tenant, "evidence", []byte(uuid.NewString()))
	if err != nil {
		t.Fatal(err)
	}
	replicate := func(a, b Store) {
		t.Helper()
		if n, err := CopySnapshot(ctx, a, b, tenant, []string{ref}); err != nil || n != 1 {
			t.Fatalf("copied %d: %v", n, err)
		}
	}
	replicate(src, backup)
	replicate(src, backup)
	if _, err := backup.Get(ctx, "other", ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-tenant read: %v", err)
	}
	if err := src.Delete(ctx, tenant, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Get(ctx, tenant, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("lost object still present: %v", err)
	}
	replicate(backup, src)
	data, err := src.Get(ctx, tenant, ref)
	if err != nil || Hash(data) != h {
		t.Fatalf("unverified restore: %v", err)
	}
	t.Logf("duplicate backup, tenant rejection, loss, restore and original hash verified %s", h)
}
