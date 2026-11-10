// Codex supplemental tests after source ingestion and original core audit.
// These are real exclusive pgx connections with an existing caller-owned TX.
package protocol_test

import (
	"errors"
	"github.com/jackc/pgx/v5"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
	"testing"
)

func TestNewStoreDoesNotCommitCallerOwnedTransaction(t *testing.T) {
	e := newEnvironment(t, nil, true)
	_, err := e.admin.Exec(e.ctx, `CREATE TABLE public.owned_caller_sentinel(id int PRIMARY KEY); GRANT INSERT ON public.owned_caller_sentinel TO protocol_runtime`)
	noErr(t, err)
	conn := connect(t, e.ctx, e.socket, e.role, nil)
	tx, err := conn.Begin(e.ctx)
	noErr(t, err)
	defer rollbackOwned(tx)
	_, err = tx.Exec(e.ctx, "INSERT INTO public.owned_caller_sentinel VALUES(1)")
	noErr(t, err)
	_, err = p.NewStore(e.ctx, conn, e.cfg)
	var count int
	noErr(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM public.owned_caller_sentinel").Scan(&count))
	code := "NONE"
	var le *p.LedgerError
	if errors.As(err, &le) {
		code = le.Code
	}
	t.Log("closed outcome", code, "observer sentinel count", count, "driver TX status", string(conn.PgConn().TxStatus()))
	errorCode(t, err, "DB_BUSY", 503)
	check(t, conn.PgConn().TxStatus() == 'T' && count == 0, "SDK changed/committed caller-owned TX")
	noErr(t, tx.Rollback(e.ctx))
	noErr(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM public.owned_caller_sentinel").Scan(&count))
	check(t, count == 0, "caller rollback failed to preserve sentinel absence")
}
func TestInitializeNewDoesNotCommitCallerOwnedTransaction(t *testing.T) {
	e := newEnvironment(t, nil, false)
	_, err := e.admin.Exec(e.ctx, `CREATE TABLE public.owned_caller_sentinel(id int PRIMARY KEY)`)
	noErr(t, err)
	conn := connect(t, e.ctx, e.socket, "lab", nil)
	tx, err := conn.BeginTx(e.ctx, pgx.TxOptions{})
	noErr(t, err)
	defer rollbackOwned(tx)
	_, err = tx.Exec(e.ctx, "INSERT INTO public.owned_caller_sentinel VALUES(1)")
	noErr(t, err)
	err = p.InitializeNew(e.ctx, conn, e.cfg)
	var count int
	var namespace bool
	noErr(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM public.owned_caller_sentinel").Scan(&count))
	noErr(t, e.admin.QueryRow(e.ctx, "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname='protocol_v1')").Scan(&namespace))
	code := "NONE"
	var le *p.LedgerError
	if errors.As(err, &le) {
		code = le.Code
	}
	t.Log("closed outcome", code, "observer sentinel count", count, "namespace committed", namespace, "driver TX status", string(conn.PgConn().TxStatus()))
	errorCode(t, err, "DB_BUSY", 503)
	check(t, conn.PgConn().TxStatus() == 'T' && count == 0 && !namespace, "bootstrap changed/committed caller-owned TX")
	noErr(t, tx.Rollback(e.ctx))
	noErr(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM public.owned_caller_sentinel").Scan(&count))
	check(t, count == 0, "caller rollback failed to preserve sentinel absence")
}
