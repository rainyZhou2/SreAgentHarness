package main

import "errors"

// Lock clears the in-memory OIDC access token while keeping the refresh token
// in the OS keychain. Only SSO sessions can be unlocked without re-entering a token.
func (a *App) Lock() error {
	a.mu.Lock()
	if a.settings.OIDC == nil {
		a.mu.Unlock()
		return errors.New("locking requires an SSO session")
	}
	a.clearSessionLocked()
	a.locked = true
	a.mu.Unlock()
	a.logEvent("info", "session locked")
	return nil
}

// Unlock refreshes the OIDC session and reconnects the client.
func (a *App) Unlock() (map[string]any, error) {
	a.mu.Lock()
	locked := a.locked
	a.mu.Unlock()
	if !locked {
		return nil, errors.New("session is not locked")
	}
	who := a.restoreOIDC()
	if who == nil {
		return nil, errors.New("session refresh failed; sign in again")
	}
	a.refreshApprovals()
	return who, nil
}

// Locked reports whether the UI should show the lock screen.
func (a *App) Locked() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.locked
}
