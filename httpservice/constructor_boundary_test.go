// Native regression from root/D independent DATA finding NEW-02. Fixture SQL
// belongs only to this owned laboratory, never to a public service callback.
package httpservice_test

import (
	"errors"
	"github.com/jackc/pgx/v5"
	"github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/httpservice"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
	"testing"
)

func TestConstructorRefusalPreservesCallerTransaction(t *testing.T) {
	e := newLab(t, 1)
	_, err := e.admin.Exec(e.ctx, "CREATE TABLE public.constructor_probe(value integer NOT NULL); GRANT SELECT,INSERT ON public.constructor_probe TO protocol_runtime")
	ok(t, err)
	caller := connect(t, e.ctx, e.socket, "protocol_runtime")
	tx, err := caller.Begin(e.ctx)
	ok(t, err)
	defer tx.Rollback(e.ctx)
	_, err = tx.Exec(e.ctx, "INSERT INTO public.constructor_probe(value) VALUES(17)")
	ok(t, err)
	var before int
	ok(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM public.constructor_probe").Scan(&before))
	require(t, before == 0, "fixture must be uncommitted to independent observer")
	service, err := httpservice.New(e.ctx, e.cfg, []*pgx.Conn{caller, nil})
	require(t, service == nil && err != nil, "second nil connection must refuse ownership")
	var after int
	ok(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM public.constructor_probe").Scan(&after))
	state := caller.PgConn().TxStatus()
	if after != 0 || state != 'T' {
		t.Fatalf("constructor refusal changed caller transaction: independent_committed_rows=%d tx_status=%q; expected0/T", after, state)
	}
}

func TestConstructorWholePreflightBeforeAnyStoreSQL(t *testing.T) {
	e := newLab(t, 1)
	caller := connect(t, e.ctx, e.socket, "protocol_runtime")
	for _, kind := range []string{"nil-later", "duplicate", "closed-later", "transaction"} {
		t.Run(kind, func(t *testing.T) {
			tx, err := caller.Begin(e.ctx)
			ok(t, err)
			defer tx.Rollback(e.ctx)
			conns := []*pgx.Conn{caller}
			want := "DB_BUSY"
			switch kind {
			case "nil-later":
				conns = append(conns, nil)
				want = "SCHEMA"
			case "duplicate":
				conns = append(conns, caller)
				want = "SCHEMA"
			case "closed-later":
				closed := connect(t, e.ctx, e.socket, "protocol_runtime")
				ok(t, closed.Close(e.ctx))
				conns = append(conns, closed)
				want = "DB_FAILURE"
			}
			got, err := httpservice.New(e.ctx, e.cfg, conns)
			var le *p.LedgerError
			require(t, got == nil && errors.As(err, &le) && le.Code == want, "wrong constructor refusal")
			require(t, caller.PgConn().TxStatus() == 'T', "preflight touched caller TX")
		})
	}
	rows, err := caller.Query(e.ctx, "SELECT generate_series(1,2)")
	ok(t, err)
	require(t, caller.PgConn().IsBusy(), "busy fixture not established")
	got, err := httpservice.New(e.ctx, e.cfg, []*pgx.Conn{caller})
	var le *p.LedgerError
	require(t, got == nil && errors.As(err, &le) && le.Code == "DB_BUSY", "busy connection not refused before Store")
	require(t, rows.Next(), "preflight consumed caller rows")
	var value int
	ok(t, rows.Scan(&value))
	require(t, value == 1, "preflight altered caller result")
	rows.Close()
	for _, kind := range []string{"units9", "credentials17"} {
		t.Run(kind, func(t *testing.T) {
			cfg := e.cfg
			if kind == "units9" {
				cfg.Units = make([]string, 9)
			} else {
				cfg.Credentials = make([]p.Credential, 17)
			}
			got, err := httpservice.New(e.ctx, cfg, []*pgx.Conn{caller})
			var le *p.LedgerError
			require(t, got == nil && errors.As(err, &le) && le.Code == "SCHEMA" && caller.PgConn().TxStatus() == 'I', "count-bound preflight refusal")
		})
	}
}
