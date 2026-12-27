package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

type sessionSecrets map[string]string

func (s sessionSecrets) Get(_, user string) (string, error) { return s[user], nil }
func (s sessionSecrets) Set(_, user, value string) error {
	s[user] = value
	return nil
}
func (s sessionSecrets) Delete(_, user string) error {
	delete(s, user)
	return nil
}

func TestOIDCSessionBoundToVerifiedIdentity(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	t.Setenv("AppData", dir)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		base := "http://" + r.Host
		fmt.Fprintf(w, `{"issuer":%q,"authorization_endpoint":%q,"token_endpoint":%q}`, base, base+"/authorize", base+"/token")
	})
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		switch r.FormValue("refresh_token") {
		case "first":
			fmt.Fprint(w, `{"access_token":"one","refresh_token":"second","expires_in":3600}`)
		case "second":
			fmt.Fprint(w, `{"access_token":"two","expires_in":3600}`)
		default:
			http.Error(w, "invalid token", http.StatusBadRequest)
		}
	})
	mux.HandleFunc("GET /api/whoami", func(w http.ResponseWriter, r *http.Request) {
		switch r.Header.Get("Authorization") {
		case "Bearer one", "Bearer two":
			fmt.Fprint(w, `{"subject":"operator"}`)
		default:
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	key := oidcSecretUser(srv.URL, "operator")
	secrets := sessionSecrets{key: "first"}
	app := &App{ctx: ctx, secrets: secrets, emit: func(string, any) {}, settings: Settings{
		ServerURL: srv.URL, Mode: "remote", OIDC: &OIDCSettings{Issuer: srv.URL, ClientID: "desktop", Subject: "operator"},
	}}
	if who := app.restoreOIDC(); who["subject"] != "operator" || secrets[key] != "second" {
		t.Fatal("failed to restore and rotate refresh token")
	}
	old := app.client
	if old.Creds.Token != "" || old.TokenSource() != "one" {
		t.Fatal("access token must only be available through this session")
	}
	if err := app.Lock(); err != nil || app.Connected() || old.TokenSource() != "" || app.oidcRefresh != "" {
		t.Fatal("lock did not invalidate session")
	}
	if _, err := app.Unlock(); err != nil || app.locked || app.client.TokenSource() != "two" || app.oidcRefresh != "second" {
		t.Fatalf("failed to unlock without a rotated refresh token: %v", err)
	}
	if err := old.Get(ctx, "/api/whoami", nil); err == nil || old.TokenSource() != "" {
		t.Fatal("stale connection used the unlocked session")
	}
	active := app.client
	if err := app.SetNetwork(NetworkSettings{}); err != nil || app.client == active || app.client.TokenSource() != "two" {
		t.Fatal("network change did not replace the client while preserving identity")
	}
	if err := app.Disconnect(); err != nil || active.TokenSource() != "" || secrets[key] != "" || app.restoreOIDC() != nil {
		t.Fatal("logout did not revoke the session")
	}
	app.settings.SignedOut = false
	app.settings.OIDC = &OIDCSettings{Issuer: srv.URL, ClientID: "desktop", Subject: "other"}
	secrets[oidcSecretUser(srv.URL, "other")] = "second"
	if app.restoreOIDC() != nil || app.Connected() || app.oidcAccess != "" {
		t.Fatal("restored a different account")
	}
}
