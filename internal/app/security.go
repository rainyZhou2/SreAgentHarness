package app

import (
	"github.com/jackc/pgx/v5/pgxpool"

	"go-sre-harness/internal/security"
	securitywire "go-sre-harness/internal/security/wire"
	"go-sre-harness/internal/store/cpsql"
	"go-sre-harness/internal/store/cpsql/pglisten"
)

type SecurityConfig = securitywire.Config

func securityMode(getenv func(string) string) (security.Mode, error) {
	return security.ParseMode(getenv("HARNESS_SECURITY_MODE"))
}

func securityListener(pool *pgxpool.Pool, runtime *securitywire.Runtime) *pglisten.SecurityListener {
	return &pglisten.SecurityListener{
		Config: pool.Config().ConnConfig.Copy(),
		Invalidate: func(event cpsql.SecurityNotification) {
			runtime.Cache.Invalidate(event.TenantID, event.ScopeID)
		},
	}
}
