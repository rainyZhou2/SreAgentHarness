package capability

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/rsa"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Delegation carries the short-lived caller/action context passed to
// delegation-capable backends (§9.1 #2). Background alert jobs run under a
// restricted service identity; there is never a global admin fallback.
type Delegation struct {
	TenantID string
	Subject  string
	Groups   []string
	Purpose  string
	WorkID   string
	ActionID string
	Target   string
	ReadOnly bool
	Now      time.Time
}

type delegationKey struct{}

// WithDelegation attaches short-lived delegation context to ctx.
func WithDelegation(ctx context.Context, d Delegation) context.Context {
	cp := d
	cp.Groups = append([]string(nil), d.Groups...)
	return context.WithValue(ctx, delegationKey{}, cp)
}

// DelegationFrom reads the delegation context from ctx.
func DelegationFrom(ctx context.Context) (Delegation, bool) {
	d, ok := ctx.Value(delegationKey{}).(Delegation)
	return d, ok
}

// ImpersonationConfig configures Kubernetes user/group/extra header
// impersonation per request (§9.1 #2). When enabled, write or read calls
// run under a tenant-scoped identity rather than the transport SA's own
// cluster-wide privileges, and requests without valid tenant/subject context
// are refused before reaching the network (no global admin fallback).
type ImpersonationConfig struct {
	// Enabled turns on Kubernetes Impersonate-* headers.
	Enabled bool `json:"enabled,omitempty"`
	// UserTemplate formats Impersonate-User using ${tenant} and ${subject}
	// (default "harness:${tenant}:${subject}").
	UserTemplate string `json:"user_template,omitempty"`
	// GroupsTemplate formats Impersonate-Group entries (default
	// ["harness:tenant:${tenant}"]).
	GroupsTemplate []string `json:"groups_template,omitempty"`
	// DefaultServiceSubject is the restricted service subject used for
	// background collection/alerts when no interactive user is present
	// (e.g. "alert-collector"; empty refuses unattributed calls).
	DefaultServiceSubject string `json:"default_service_subject,omitempty"`
	// RequireDelegationForWrites refuses non-GET calls when explicit
	// Delegation context is missing or expired (default true when Enabled).
	RequireDelegationForWrites *bool `json:"require_delegation_for_writes,omitempty"`
}

var safePrincipalRe = regexp.MustCompile(`^[a-zA-Z0-9._:@/-]{1,128}$`)

func validateImpersonation(cfg *ImpersonationConfig) error {
	if cfg == nil || !cfg.Enabled {
		return nil
	}
	if cfg.UserTemplate == "" {
		cfg.UserTemplate = "harness:${tenant}:${subject}"
	}
	if !strings.Contains(cfg.UserTemplate, "${tenant}") {
		return fmt.Errorf("%w: impersonation.user_template must bind ${tenant}", ErrInvalid)
	}
	if len(cfg.GroupsTemplate) == 0 {
		cfg.GroupsTemplate = []string{"harness:tenant:${tenant}"}
	}
	if cfg.DefaultServiceSubject != "" && !safePrincipalRe.MatchString(cfg.DefaultServiceSubject) {
		return fmt.Errorf("%w: invalid default_service_subject", ErrInvalid)
	}
	return nil
}

func (c *Client) impersonationHeaders(ctx context.Context, method string) (map[string]string, error) {
	imp := c.cfg.Impersonate
	if imp == nil || !imp.Enabled {
		return nil, nil
	}
	requireWrite := imp.RequireDelegationForWrites == nil || *imp.RequireDelegationForWrites
	isWrite := method != "GET" && method != "HEAD"

	d, ok := DelegationFrom(ctx)
	if !ok {
		if isWrite && requireWrite {
			return nil, fmt.Errorf("%w: delegated caller identity is required for write %s (no global admin fallback)", ErrInvalid, method)
		}
		if c.cfg.BoundTenant == "" || imp.DefaultServiceSubject == "" {
			return nil, fmt.Errorf("%w: missing tenant or restricted service identity for impersonated call", ErrInvalid)
		}
		d = Delegation{
			TenantID: c.cfg.BoundTenant,
			Subject:  imp.DefaultServiceSubject,
			Purpose:  "background_readonly",
			ReadOnly: true,
		}
	}
	if c.cfg.BoundTenant != "" && d.TenantID != c.cfg.BoundTenant {
		return nil, fmt.Errorf("%w: delegation tenant %q does not match adapter tenant %q", ErrInvalid, d.TenantID, c.cfg.BoundTenant)
	}
	if isWrite && d.ReadOnly {
		return nil, fmt.Errorf("%w: read-only delegated identity cannot perform %s", ErrInvalid, method)
	}
	if !safePrincipalRe.MatchString(d.TenantID) || !safePrincipalRe.MatchString(d.Subject) {
		return nil, fmt.Errorf("%w: invalid delegated tenant or subject", ErrInvalid)
	}
	// Forbid system:masters or cluster-admin escalation via impersonation.
	repl := strings.NewReplacer("${tenant}", d.TenantID, "${subject}", d.Subject)
	user := repl.Replace(imp.UserTemplate)
	if strings.EqualFold(user, "system:admin") || strings.HasPrefix(strings.ToLower(user), "system:masters") {
		return nil, fmt.Errorf("%w: privileged cluster-admin impersonation is forbidden", ErrInvalid)
	}
	hdrs := map[string]string{
		"Impersonate-User": user,
	}
	var groups []string
	for _, gt := range imp.GroupsTemplate {
		g := repl.Replace(gt)
		if strings.EqualFold(g, "system:masters") {
			return nil, fmt.Errorf("%w: system:masters group impersonation is forbidden", ErrInvalid)
		}
		if g != "" {
			groups = append(groups, g)
		}
	}
	for _, g := range d.Groups {
		if strings.EqualFold(g, "system:masters") {
			return nil, fmt.Errorf("%w: system:masters group impersonation is forbidden", ErrInvalid)
		}
		if safePrincipalRe.MatchString(g) {
			groups = append(groups, g)
		}
	}
	if len(groups) > 0 {
		// Standard Kubernetes API accepts repeated Impersonate-Group headers;
		// Client.Do joins or sets primary group plus scoped extras.
		hdrs["Impersonate-Group"] = groups[0]
		if len(groups) > 1 {
			hdrs["Impersonate-Extra-Harness-Groups"] = strings.Join(groups[1:], ",")
		}
	}
	hdrs["Impersonate-Extra-Harness-Tenant"] = d.TenantID
	if d.Purpose != "" && safePrincipalRe.MatchString(d.Purpose) {
		hdrs["Impersonate-Extra-Harness-Purpose"] = d.Purpose
	}
	if d.WorkID != "" && safePrincipalRe.MatchString(d.WorkID) {
		hdrs["Impersonate-Extra-Harness-Work"] = d.WorkID
	}
	if d.ActionID != "" && safePrincipalRe.MatchString(d.ActionID) {
		hdrs["Impersonate-Extra-Harness-Action"] = d.ActionID
	}
	return hdrs, nil
}

// TokenSigner mints short-lived, audience-, tenant- and purpose-bound OIDC/JWT
// credentials for backends that accept delegated tokens (§9.1 #2).
type TokenSigner struct {
	Issuer string
	KeyID  string
	Signer crypto.Signer
	MaxTTL time.Duration // default 5m, capped at 15m
}

// ScopedTokenRequest specifies the strictly bounded claims of a delegated token.
type ScopedTokenRequest struct {
	TenantID string
	Subject  string
	Audience string
	Purpose  string
	Target   string
	WorkID   string
	ActionID string
	TTL      time.Duration
	Now      time.Time
}

// Mint signs a short-lived JWT scoped to tenant, audience, purpose and TTL.
func (s TokenSigner) Mint(req ScopedTokenRequest) (string, time.Time, error) {
	if s.Issuer == "" || s.Signer == nil {
		return "", time.Time{}, fmt.Errorf("%w: token signer requires issuer and private key", ErrInvalid)
	}
	if req.TenantID == "" || req.Subject == "" || req.Audience == "" || req.Purpose == "" {
		return "", time.Time{}, fmt.Errorf("%w: tenant, subject, audience and purpose are required", ErrInvalid)
	}
	if !safePrincipalRe.MatchString(req.TenantID) || !safePrincipalRe.MatchString(req.Subject) {
		return "", time.Time{}, fmt.Errorf("%w: invalid tenant or subject identifier", ErrInvalid)
	}
	now := req.Now.UTC()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	maxTTL := s.MaxTTL
	if maxTTL <= 0 || maxTTL > 15*time.Minute {
		maxTTL = 5 * time.Minute
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = maxTTL
	}
	if ttl > maxTTL {
		return "", time.Time{}, fmt.Errorf("%w: requested token TTL %s exceeds max %s", ErrInvalid, ttl, maxTTL)
	}
	exp := now.Add(ttl)

	var method jwt.SigningMethod
	switch k := s.Signer.Public().(type) {
	case *ecdsa.PublicKey:
		method = jwt.SigningMethodES256
	case *rsa.PublicKey:
		method = jwt.SigningMethodRS256
	default:
		return "", time.Time{}, fmt.Errorf("%w: unsupported signer key type %T", ErrInvalid, k)
	}

	claims := jwt.MapClaims{
		"iss":       s.Issuer,
		"sub":       req.Subject,
		"aud":       req.Audience,
		"iat":       now.Unix(),
		"nbf":       now.Unix(),
		"exp":       exp.Unix(),
		"tenant_id": req.TenantID,
		"purpose":   req.Purpose,
	}
	if req.Target != "" {
		claims["target_ref"] = req.Target
	}
	if req.WorkID != "" {
		claims["work_id"] = req.WorkID
	}
	if req.ActionID != "" {
		claims["action_id"] = req.ActionID
	}
	tok := jwt.NewWithClaims(method, claims)
	if s.KeyID != "" {
		tok.Header["kid"] = s.KeyID
	}
	signed, err := tok.SignedString(s.Signer)
	if err != nil {
		return "", time.Time{}, err
	}
	return signed, exp, nil
}

// VerifyScopedToken validates a delegated token against expected tenant,
// audience, purpose and expiration time (zero leeway for expired tokens).
func VerifyScopedToken(raw string, pub crypto.PublicKey, issuer, wantTenant, wantAudience, wantPurpose string, now time.Time) (jwt.MapClaims, error) {
	if wantTenant == "" || wantAudience == "" || wantPurpose == "" {
		return nil, fmt.Errorf("%w: expected tenant, audience and purpose are required", ErrInvalid)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	claims := jwt.MapClaims{}
	_, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		return pub, nil
	}, jwt.WithValidMethods([]string{"ES256", "RS256"}),
		jwt.WithIssuer(issuer),
		jwt.WithAudience(wantAudience),
		jwt.WithExpirationRequired(),
		jwt.WithTimeFunc(func() time.Time { return now }),
	)
	if err != nil {
		return nil, err
	}
	if gotTenant, _ := claims["tenant_id"].(string); gotTenant != wantTenant {
		return nil, fmt.Errorf("%w: token tenant %q does not match %q", ErrInvalid, gotTenant, wantTenant)
	}
	if gotPurpose, _ := claims["purpose"].(string); gotPurpose != wantPurpose {
		return nil, fmt.Errorf("%w: token purpose %q does not match %q", ErrInvalid, gotPurpose, wantPurpose)
	}
	return claims, nil
}
