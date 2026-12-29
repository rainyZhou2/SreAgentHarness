package app

import "testing"

func TestDatabasePoolBudget(t *testing.T) {
	for _, cap := range []string{"-1", "0", "x", "65536"} {
		if _, err := databaseConfig(func(k string) string {
			if k == "HARNESS_DB_POOL_MAX" {
				return cap
			}
			return ""
		}); err == nil {
			t.Fatalf("accepted %q", cap)
		}
	}
	d, err := databaseConfig(func(k string) string {
		if k == "HARNESS_DB_POOL_MAX" {
			return "8"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	for query, want := range map[string]int32{"pool_max_conns=4": 4, "pool_max_conns=150": 8, "pool_max_conns=10&pool_min_conns=9": 0, "pool_min_idle_conns=9": 0} {
		cfg, err := d.writer("postgres://localhost/db?" + query)
		if want == 0 {
			if err == nil {
				t.Errorf("accepted %s", query)
			}
			continue
		}
		if err != nil || cfg.MaxConns != want {
			t.Fatalf("query=%s want %d err=%v", query, want, err)
		}
	}
}
