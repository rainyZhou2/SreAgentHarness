package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/wailsapp/wails/v2/pkg/runtime"

	"go-sre-harness/desktop/harness"
	oidcflow "go-sre-harness/desktop/oidc"
)

const oidcKeyService = "SRE Harness"

type OIDCSettings struct {
	Issuer   string   `json:"issuer"`
	ClientID string   `json:"client_id"`
	Scopes   []string `json:"scopes,omitempty"`
	Subject  string   `json:"subject,omitempty"`
}

type publicAuthConfig struct {
	Mode     string   `json:"mode"`
	Issuer   string   `json:"issuer"`
	ClientID string   `json:"client_id"`
	Audience string   `json:"audience"`
	Scopes   []string `json:"scopes"`
}

func (a *App) ConnectOIDC(serverURL, issuer, clientID string) (map[string]any, error) {
	serverURL = strings.TrimRight(strings.TrimSpace(serverURL), "/")
	if serverURL == "" {
		return nil, errors.New(a.tr("server URL is required", "缺少服务端地址"))
	}
	if !a.native {
		return nil, errors.New(a.tr("SSO is available in the desktop app", "SSO 仅在桌面应用内可用"))
	}
	if issuer == "" || clientID == "" {
		cfg, err := a.fetchAuthConfig(serverURL)
		if err != nil {
			return nil, err
		}
		if cfg.Mode != "oidc" {
			return nil, errors.New(a.tr("the server does not offer OIDC login", "服务端未启用 OIDC 登录"))
		}
		issuer, clientID = cfg.Issuer, cfg.ClientID
	}
	a.mu.Lock()
	network := a.settings.Network
	a.mu.Unlock()
	httpClient, err := a.networkHTTP(network, 30*time.Second)
	if err != nil {
		return nil, err
	}
	client, err := oidcflow.New(oidcflow.Config{
		Issuer: issuer, ClientID: clientID, HTTP: httpClient,
		OpenURL: func(raw string) error {
			runtime.BrowserOpenURL(a.ctx, raw)
			return nil
		},
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(a.ctx, 5*time.Minute)
	defer cancel()
	tokens, err := client.Authorize(ctx)
	if err != nil {
		return nil, err
	}
	c, who, err := a.verifyOIDC(ctx, serverURL, network, tokens.AccessToken)
	if err != nil {
		return nil, err
	}
	identity := &OIDCSettings{
		Issuer: strings.TrimRight(issuer, "/"), ClientID: clientID, Subject: who["subject"].(string),
	}
	a.mu.Lock()
	next := a.settings
	next.ServerURL, next.Mode, next.SignedOut = serverURL, "remote", false
	next.Creds = harness.Credentials{Mode: "bearer"}
	next.OIDC = identity
	if err := a.persistLocked(next); err != nil {
		a.mu.Unlock()
		return nil, err
	}
	a.bindOIDCLocked(c, client, tokens)
	a.mu.Unlock()
	a.stopLocal()
	a.saveRefresh(identity, tokens.RefreshToken)
	a.ensureOIDCRefresh()
	a.logEvent("info", "signed in with OIDC")
	a.refreshApprovals()
	return who, nil
}

func (a *App) fetchAuthConfig(serverURL string) (publicAuthConfig, error) {
	ctx, cancel := context.WithTimeout(a.ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, serverURL+"/api/auth/config", nil)
	if err != nil {
		return publicAuthConfig{}, err
	}
	a.mu.Lock()
	network := a.settings.Network
	a.mu.Unlock()
	client, err := a.networkHTTP(network, 10*time.Second)
	if err != nil {
		return publicAuthConfig{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return publicAuthConfig{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return publicAuthConfig{}, errors.New(a.tr("cannot read the server login configuration", "无法读取服务端登录配置"))
	}
	var cfg publicAuthConfig
	if err := json.NewDecoder(resp.Body).Decode(&cfg); err != nil {
		return publicAuthConfig{}, err
	}
	return cfg, nil
}

func (a *App) verifyOIDC(ctx context.Context, serverURL string, network NetworkSettings, token string) (*harness.Client, map[string]any, error) {
	c, err := harness.New(serverURL, harness.Credentials{Mode: "bearer", Token: token})
	if err != nil {
		return nil, nil, err
	}
	if err := a.applyNetwork(c, network); err != nil {
		return nil, nil, err
	}
	var who map[string]any
	if err := c.Get(ctx, "/api/whoami", &who); err != nil {
		return nil, nil, err
	}
	if subject, _ := who["subject"].(string); strings.TrimSpace(subject) == "" {
		return nil, nil, errors.New("OIDC session has no subject")
	}
	c.Creds.Token = ""
	return c, who, nil
}

func (a *App) clearSessionLocked() {
	if a.stopWatch != nil {
		a.stopWatch()
		a.stopWatch = nil
	}
	a.client, a.locked = nil, false
	a.oidcClient, a.oidcRefresh = nil, ""
	a.oidcAccess, a.oidcExpiry = "", time.Time{}
}

func (a *App) bindOIDCLocked(c *harness.Client, client *oidcflow.Client, tokens *oidcflow.Tokens) {
	a.clearSessionLocked()
	identity := *a.settings.OIDC
	a.settings.OIDC = &identity
	c.TokenSource = func() string {
		a.mu.Lock()
		defer a.mu.Unlock()
		if a.settings.OIDC != &identity || a.locked || a.settings.SignedOut {
			return ""
		}
		return a.oidcAccess
	}
	a.client, a.oidcClient = c, client
	a.oidcRefresh, a.oidcAccess, a.oidcExpiry = tokens.RefreshToken, tokens.AccessToken, tokens.Expiry
}

func (a *App) saveRefresh(identity *OIDCSettings, token string) {
	if token == "" {
		return
	}
	if err := a.secrets.Set(oidcKeyService, oidcSecretUser(identity.Issuer, identity.Subject), token); err != nil {
		a.logEvent("warn", "OIDC refresh token could not be saved")
	}
}

func (a *App) restoreOIDC() map[string]any {
	a.mu.Lock()
	settings := a.settings
	a.mu.Unlock()
	if settings.SignedOut || settings.Mode != "remote" || settings.OIDC == nil || settings.OIDC.Issuer == "" || settings.OIDC.ClientID == "" {
		return nil
	}
	refresh, err := a.secrets.Get(oidcKeyService, oidcSecretUser(settings.OIDC.Issuer, settings.OIDC.Subject))
	if err != nil || refresh == "" {
		return nil
	}
	network := settings.Network
	httpClient, err := a.networkHTTP(network, 30*time.Second)
	if err != nil {
		return nil
	}
	client, err := oidcflow.New(oidcflow.Config{Issuer: settings.OIDC.Issuer, ClientID: settings.OIDC.ClientID, HTTP: httpClient})
	if err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(a.ctx, 10*time.Second)
	defer cancel()
	tokens, err := client.Refresh(ctx, refresh)
	if err != nil {
		a.logEvent("warn", "OIDC session refresh failed")
		return nil
	}
	c, who, err := a.verifyOIDC(ctx, settings.ServerURL, network, tokens.AccessToken)
	if err != nil || who["subject"] != settings.OIDC.Subject {
		a.logEvent("warn", "OIDC session restore failed")
		return nil
	}
	if tokens.RefreshToken == "" {
		tokens.RefreshToken = refresh
	}
	a.mu.Lock()
	if a.settings.OIDC != settings.OIDC || a.settings.SignedOut || a.settings.Network != network {
		a.mu.Unlock()
		return nil
	}
	a.bindOIDCLocked(c, client, tokens)
	a.mu.Unlock()
	if tokens.RefreshToken != refresh {
		a.saveRefresh(settings.OIDC, tokens.RefreshToken)
	}
	a.ensureOIDCRefresh()
	return who
}

func (a *App) ensureOIDCRefresh() {
	a.mu.Lock()
	if a.oidcLoop {
		a.mu.Unlock()
		return
	}
	a.oidcLoop = true
	a.mu.Unlock()
	go func() {
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-a.ctx.Done():
				return
			case <-ticker.C:
				a.refreshOIDC()
			}
		}
	}()
}

func (a *App) refreshOIDC() {
	a.mu.Lock()
	client, refresh, expiry := a.oidcClient, a.oidcRefresh, a.oidcExpiry
	a.mu.Unlock()
	if client == nil || refresh == "" {
		return
	}
	if !expiry.IsZero() && time.Until(expiry) > 2*time.Minute {
		return
	}
	ctx, cancel := context.WithTimeout(a.ctx, 20*time.Second)
	defer cancel()
	tokens, err := client.Refresh(ctx, refresh)
	if err != nil {
		a.logEvent("warn", "OIDC token refresh failed")
		return
	}
	a.mu.Lock()
	if a.locked || a.oidcClient != client || a.oidcRefresh != refresh {
		a.mu.Unlock()
		return
	}
	a.oidcAccess = tokens.AccessToken
	a.oidcExpiry = tokens.Expiry
	if tokens.RefreshToken != "" {
		a.oidcRefresh = tokens.RefreshToken
	}
	settings := a.settings
	a.mu.Unlock()
	if settings.OIDC != nil && tokens.RefreshToken != "" {
		a.saveRefresh(settings.OIDC, tokens.RefreshToken)
	}
}

func oidcSecretUser(issuer, subject string) string {
	return "oidc." + strings.TrimRight(issuer, "/") + "." + subject
}
