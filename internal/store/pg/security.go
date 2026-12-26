package pg

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/auth"
)

// ---------- security audit (§19.3) ----------

type AuditEntry struct {
	TenantID     string         `json:"tenant_id"`
	ActorType    string         `json:"actor_type"` // user | service | system
	ActorID      string         `json:"actor_id"`
	Action       string         `json:"action"`
	ResourceType string         `json:"resource_type"`
	ResourceID   string         `json:"resource_id,omitempty"`
	Outcome      string         `json:"outcome"` // allowed | denied | applied | rejected
	Details      map[string]any `json:"details,omitempty"`
	TraceID      string         `json:"trace_id,omitempty"`
	OccurredAt   time.Time      `json:"occurred_at"`
}

func (s *Store) Audit(ctx context.Context, e AuditEntry) error {
	var rid, trace *string
	if e.ResourceID != "" {
		rid = &e.ResourceID
	}
	if e.TraceID != "" {
		trace = &e.TraceID
	}
	if e.Details == nil {
		e.Details = map[string]any{}
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO security_audit_log (id, tenant_id, actor_type, actor_id, action,
		resource_type, resource_id, outcome, details, trace_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
		newID(), e.TenantID, e.ActorType, e.ActorID, e.Action, e.ResourceType, rid, e.Outcome, jsonb(e.Details), trace)
	return err
}

func (s *Store) ListAudit(ctx context.Context, tenantID string, limit int) ([]AuditEntry, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `SELECT tenant_id, actor_type, actor_id, action, resource_type, COALESCE(resource_id,''),
		outcome, details, COALESCE(trace_id,''), occurred_at FROM security_audit_log WHERE tenant_id=$1
		ORDER BY occurred_at DESC LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuditEntry
	for rows.Next() {
		var e AuditEntry
		if err := rows.Scan(&e.TenantID, &e.ActorType, &e.ActorID, &e.Action, &e.ResourceType, &e.ResourceID,
			&e.Outcome, &e.Details, &e.TraceID, &e.OccurredAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ---------- role bindings ----------

var _ auth.RoleSource = (*Store)(nil)

func (s *Store) RolesFor(ctx context.Context, tenantID, principalID string) ([]auth.Role, error) {
	rows, err := s.pool.Query(ctx, `SELECT role FROM role_bindings WHERE tenant_id=$1 AND principal_id=$2`, tenantID, principalID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []auth.Role
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, err
		}
		out = append(out, auth.Role(r))
	}
	return out, rows.Err()
}

func (s *Store) BindRole(ctx context.Context, tenantID, principalID string, role auth.Role, actor string) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO role_bindings (tenant_id, principal_id, role, created_by) VALUES ($1,$2,$3,$4)
		ON CONFLICT DO NOTHING`, tenantID, principalID, string(role), actor)
	return err
}

func (s *Store) UnbindRole(ctx context.Context, tenantID, principalID string, role auth.Role) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM role_bindings WHERE tenant_id=$1 AND principal_id=$2 AND role=$3`,
		tenantID, principalID, string(role))
	return err
}

// ---------- row level security (§13.7) ----------

type tenantKey struct{}

// WithTenant scopes every query made with ctx to one tenant: the pool hook
// sets app.tenant_id on the connection, and the RLS policies hide other
// tenants' rows. Background roles (workers, reconciler) leave it unset.
// RLS only binds roles without BYPASSRLS (i.e. not superusers).
func WithTenant(ctx context.Context, tenantID string) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenantID)
}

// ConfigureRLS installs the pool hooks that apply WithTenant.
func ConfigureRLS(cfg *pgxpool.Config) {
	configureSessions(cfg, false)
}

// ConfigureWriter checks both new connections and pooled sessions that may
// have been demoted since the last checkout. Never replay a failed write.
func ConfigureWriter(cfg *pgxpool.Config) {
	if cfg.ConnConfig.ConnectTimeout == 0 {
		cfg.ConnConfig.ConnectTimeout = 5 * time.Second
	}
	validate := cfg.ConnConfig.ValidateConnect
	cfg.ConnConfig.ValidateConnect = func(ctx context.Context, conn *pgconn.PgConn) error {
		if validate != nil {
			if err := validate(ctx, conn); err != nil {
				return err
			}
		}
		return pgconn.ValidateConnectTargetSessionAttrsReadWrite(ctx, conn)
	}
	configureSessions(cfg, true)
}

func configureSessions(cfg *pgxpool.Config, writer bool) {
	query := `SELECT set_config('app.tenant_id', $1, false)`
	if writer {
		query += ` WHERE NOT pg_is_in_recovery() AND current_setting('transaction_read_only') = 'off'`
	}
	cfg.PrepareConn = func(ctx context.Context, c *pgx.Conn) (bool, error) {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		t, _ := ctx.Value(tenantKey{}).(string)
		tag, err := c.Exec(ctx, query, t)
		return err == nil && tag.RowsAffected() == 1, nil
	}
	cfg.AfterRelease = func(c *pgx.Conn) bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := c.Exec(ctx, `SELECT set_config('app.tenant_id', '', false)`)
		return err == nil
	}
}

// RoleBinding is one principal-role grant.
type RoleBinding struct {
	PrincipalID string    `json:"principal_id"`
	Role        auth.Role `json:"role"`
	CreatedBy   string    `json:"created_by"`
	CreatedAt   time.Time `json:"created_at"`
}

// ListRoleBindings returns the tenant's grants, stable by principal and role.
func (s *Store) ListRoleBindings(ctx context.Context, tenantID string) ([]RoleBinding, error) {
	rows, err := s.pool.Query(ctx, `SELECT principal_id, role, created_by, created_at
		FROM role_bindings WHERE tenant_id=$1 ORDER BY principal_id, role`, tenantID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RoleBinding
	for rows.Next() {
		var b RoleBinding
		if err := rows.Scan(&b.PrincipalID, &b.Role, &b.CreatedBy, &b.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// RevocationEvent is one append-only revocation record.
type RevocationEvent struct {
	ID        string    `json:"id"`
	Scope     string    `json:"scope"`
	ScopeID   string    `json:"scope_id"`
	Version   int64     `json:"version"`
	ActorID   string    `json:"actor_id"`
	Reason    string    `json:"reason"`
	CreatedAt time.Time `json:"created_at"`
}

// ListRevocations returns the newest revocation events for a tenant.
func (s *Store) ListRevocations(ctx context.Context, tenantID string, limit int) ([]RevocationEvent, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.pool.Query(ctx, `SELECT id::text, scope_type, scope_id, scope_version, actor_id, reason, created_at
		FROM security_revocation_event WHERE tenant_id=$1 ORDER BY created_at DESC LIMIT $2`, tenantID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RevocationEvent
	for rows.Next() {
		var e RevocationEvent
		if err := rows.Scan(&e.ID, &e.Scope, &e.ScopeID, &e.Version, &e.ActorID, &e.Reason, &e.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
