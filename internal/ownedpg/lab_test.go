// Codex support integration test after core freeze, not pre-source/model tests.
package ownedpg

import (
	"context"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
	"os"
	"testing"
	"time"
)

func TestOwnedLabIgnoresInheritedPGSettingsAndCleansAllResources(t *testing.T) {
	for k, v := range map[string]string{"PGHOST": "/not-the-lab", "PGHOSTADDR": "192.0.2.1", "PGPORT": "not-a-port", "PGUSER": "not-the-actor", "PGDATABASE": "not-the-database", "PGPASSWORD": "synthetic-inherited-value", "PGSERVICE": "not-a-service", "PGSERVICEFILE": "/nonexistent-fixture-service", "PGPASSFILE": "/nonexistent-fixture-pass", "PGCONNECT_TIMEOUT": "not-a-time", "PGTARGETSESSIONATTRS": "not-an-attribute", "PGOPTIONS": "-c search_path=not_the_lab", "PGAPPNAME": "not-the-demo", "PGCLIENTENCODING": "not-an-encoding", "PGSSLMODE": "verify-full", "PGSSLCERT": "/nonexistent-fixture-cert", "PGSSLKEY": "/nonexistent-fixture-key"} {
		t.Setenv(k, v)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	lab, err := Start(ctx)
	if err != nil {
		t.Fatal("owned fixed lab startup failed")
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = lab.Close(ctx)
	}()
	if len(lab.Connections()) != 8 {
		t.Fatal("runtime connection cap/fixture")
	}
	cfg := lab.Config()
	cfg.Units[0] = "changed"
	cfg.Credentials[0].ActorID = "changed"
	if lab.Config().Units[0] != "A" || lab.Config().Credentials[0].ActorID != "actor-a" {
		t.Fatal("configuration write-through")
	}
	for _, conn := range lab.Connections() {
		var role, path, app string
		if conn.QueryRow(ctx, "SELECT current_user,current_setting('search_path'),current_setting('application_name')").Scan(&role, &path, &app) != nil {
			t.Fatal("native runtime session unavailable")
		}
		if role != "protocol_runtime" || path != "protocol_v1, pg_catalog" || app != "protocolo-lab" {
			t.Fatal("inherited session authority/configuration")
		}
		if _, err := p.NewStore(ctx, conn, lab.Config()); err != nil {
			t.Fatal("actual SDK rejected reopened owned runtime session")
		}
	}
	root := lab.root
	cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
	err = lab.Close(cleanup)
	stop()
	if err != nil {
		t.Fatal("owned lab cleanup failed")
	}
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatal("owned PG directory not removed")
	}
	select {
	case <-lab.stopped:
	default:
		t.Fatal("owned postmaster not reaped")
	}
	for _, conn := range lab.conns {
		if !conn.IsClosed() {
			t.Fatal("runtime connection not closed")
		}
	}
}

// Independent peer identified three additional pgx parser env inputs after the
// first17-setting proof. This regression was authored after that DATA review.
func TestOwnedLabIgnoresAdditionalPGAuthenticationEnv(t *testing.T) {
	for _, item := range []struct{ name, value string }{{"PGSSLCERTMODE", ""}, {"PGCHANNELBINDING", "invalid"}, {"PGREQUIREAUTH", "invalid"}} {
		t.Run(item.name, func(t *testing.T) {
			t.Setenv(item.name, item.value)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			lab, err := Start(ctx)
			if err != nil {
				t.Fatal("owned lab inherited extra PG auth/parser environment")
			}
			cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
			defer stop()
			if lab.Close(cleanup) != nil {
				t.Fatal("owned lab cleanup failed")
			}
		})
	}
}
