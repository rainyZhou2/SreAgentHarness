// Package modelrunner resolves a Docker Model Runner tag to an installed local digest.
package modelrunner

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const BaseURL = "http://localhost/engines/v1"

var digest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

func Transport(socket string) (*http.Transport, error) {
	st, err := os.Lstat(socket)
	if err != nil || !filepath.IsAbs(socket) || filepath.Base(socket) != "inference.sock" || st.Mode()&os.ModeSocket == 0 {
		return nil, errors.New("expected a local Docker Model Runner inference socket")
	}
	dialer := net.Dialer{Timeout: 5 * time.Second}
	return &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		},
		MaxResponseHeaderBytes: 16384, DisableKeepAlives: true, DisableCompression: true,
	}, nil
}

func Resolve(ctx context.Context, socket, alias string) (string, error) {
	transport, err := Transport(socket)
	if err != nil {
		return "", err
	}
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost/models", nil)
	if err != nil {
		return "", err
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", errors.New("local model inventory unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", errors.New("local model inventory unavailable")
	}
	return installed(resp.Body, alias)
}

func installed(body io.Reader, alias string) (string, error) {
	const limit = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(body, limit+1))
	var entries []struct {
		ID   string   `json:"id"`
		Tags []string `json:"tags"`
	}
	if err != nil || len(raw) > limit || json.Unmarshal(raw, &entries) != nil {
		return "", errors.New("invalid or oversized local model inventory")
	}
	var id string
	for _, entry := range entries {
		if strings.HasPrefix(alias, "sha256:") {
			if entry.ID != alias {
				continue
			}
		} else if !slices.Contains(entry.Tags, alias) && !slices.Contains(entry.Tags, "docker.io/"+alias) {
			continue
		}
		if id != "" || !digest.MatchString(entry.ID) {
			return "", errors.New("ambiguous or invalid local model digest")
		}
		id = entry.ID
	}
	if id == "" || alias == "" {
		return "", errors.New("model not installed locally")
	}
	return id, nil
}
