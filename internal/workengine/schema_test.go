package workengine

import (
	"testing"

	"go-sre-harness/migrations"
)

func TestExpectedSchemaMatchesTeamMigrations(t *testing.T) {
	versions := migrations.Versions()
	if got := versions[len(versions)-1]; got != ExpectedSchema() {
		t.Fatalf("expected schema %q, migrations end at %q", ExpectedSchema(), got)
	}
}
