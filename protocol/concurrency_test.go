package protocol_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
)

type raceResult struct {
	result p.MutationResult
	err    error
}

func seedPending(t *testing.T, e *environment) {
	t.Helper()
	e.create(t, "C1")
	e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: "doc", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{'A', 0, '\n'}})
	e.apply(t, e.store, "actor-a", p.SendCommand{CaseID: "C1", Key: "send", ExpectedRevision: 2, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
}
func rollbackOwned(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}

// Access-exclusive ownership is a database barrier, not a sleep-based race guess.
// Clients must both be observed waiting on real PG locks before release.
func compete(t *testing.T, e *environment, actors [2]string, commands [2]p.Command) [2]raceResult {
	t.Helper()
	stores := [2]*p.Store{}
	conns := [2]*pgx.Conn{}
	for i := range stores {
		stores[i], conns[i] = e.newStore(t, nil, e.cfg)
	}
	names := e.tables(t)
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = pgx.Identifier{"protocol_v1", name}.Sanitize()
	}
	blocker, err := e.admin.Begin(e.ctx)
	noErr(t, err)
	defer rollbackOwned(blocker)
	_, err = blocker.Exec(e.ctx, "LOCK TABLE "+strings.Join(quoted, ",")+" IN ACCESS EXCLUSIVE MODE")
	noErr(t, err)
	observer := connect(t, e.ctx, e.socket, "lab", nil)
	ctx, cancel := context.WithTimeout(e.ctx, 8*time.Second)
	defer cancel()
	start := make(chan struct{})
	results := [2]chan raceResult{make(chan raceResult, 1), make(chan raceResult, 1)}
	for i := range stores {
		go func(i int) {
			<-start
			r, err := stores[i].Execute(ctx, e.tokens[actors[i]], commands[i])
			results[i] <- raceResult{r, err}
		}(i)
	}
	close(start)
	deadline := time.Now().Add(3 * time.Second)
	for {
		var waiting int
		err = observer.QueryRow(e.ctx, "SELECT count(*) FROM pg_stat_activity WHERE pid IN($1,$2) AND wait_event_type='Lock'", int32(conns[0].PgConn().PID()), int32(conns[1].PgConn().PID())).Scan(&waiting)
		noErr(t, err)
		if waiting == 2 {
			break
		}
		check(t, time.Now().Before(deadline), "both real clients did not reach owned PG lock barrier")
		time.Sleep(5 * time.Millisecond)
	}
	noErr(t, blocker.Commit(e.ctx))
	var out [2]raceResult
	for i := range out {
		select {
		case out[i] = <-results[i]:
		case <-ctx.Done():
			t.Fatal("controlled concurrent operations did not finish")
		}
	}
	return out
}

func TestAcceptCancelRaceHasOneTransactionalWinner(t *testing.T) {
	e := newEnvironment(t, nil, true)
	seedPending(t, e)
	out := compete(t, e, [2]string{"actor-b", "actor-a"}, [2]p.Command{p.AcceptCommand{CaseID: "C1", Key: "race-accept", ExpectedRevision: 3, TransferID: "T1"}, p.CancelCommand{CaseID: "C1", Key: "race-cancel", ExpectedRevision: 3, TransferID: "T1"}})
	winners := 0
	for _, r := range out {
		if r.err == nil {
			winners++
			check(t, !r.result.Replayed, "distinct requests must not claim replay")
			parsedReceipt(t, r.result.ReceiptJSON)
		} else {
			errorCode(t, r.err, "STALE_REVISION", 409)
		}
	}
	check(t, winners == 1, "Accept and Cancel must have exactly one winner")
	fresh, _ := e.newStore(t, nil, e.cfg)
	v := e.view(t, fresh, "actor-c", "C1")
	check(t, number(t, v, "revision") == 4 && v["pending_transfer"] == nil, "race must publish one terminal revision")
	exported := e.export(t, fresh, "actor-c", "C1")
	check(t, len(list(t, exported["events"])) == 4, "race appended extra events")
	transfer := mapValue(t, list(t, exported["transfers"])[0])
	if out[0].err == nil {
		check(t, v["custodian_unit"] == "B" && transfer["state"] == "ACCEPTED", "accept winner custody")
	} else {
		check(t, v["custodian_unit"] == "A" && transfer["state"] == "CANCELLED", "cancel winner custody")
	}
}

func TestConcurrentExactAcceptReturnsOneOriginalAndOneReplay(t *testing.T) {
	e := newEnvironment(t, nil, true)
	seedPending(t, e)
	cmd := p.AcceptCommand{CaseID: "C1", Key: "same-ack", ExpectedRevision: 3, TransferID: "T1"}
	out := compete(t, e, [2]string{"actor-b", "actor-b"}, [2]p.Command{cmd, cmd})
	noErr(t, out[0].err)
	noErr(t, out[1].err)
	check(t, out[0].result.Replayed != out[1].result.Replayed, "exact concurrent key must apply once and replay once")
	check(t, bytes.Equal(out[0].result.ReceiptJSON, out[1].result.ReceiptJSON), "concurrent replay altered receipt bytes")
	exported := e.export(t, e.store, "actor-c", "C1")
	check(t, len(list(t, exported["events"])) == 4, "exact-key concurrent replay duplicated event")
}

func TestConcurrentDistinctSendsLeaveOnePendingCustodyAtSource(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	out := compete(t, e, [2]string{"actor-a", "actor-a"}, [2]p.Command{p.SendCommand{CaseID: "C1", Key: "send-b", ExpectedRevision: 1, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")}, p.SendCommand{CaseID: "C1", Key: "send-c", ExpectedRevision: 1, TransferID: "T2", DestinationUnit: "C", Kind: p.TransferKind("FORWARD")}})
	winners := 0
	for _, r := range out {
		if r.err == nil {
			winners++
		} else {
			errorCode(t, r.err, "STALE_REVISION", 409)
		}
	}
	check(t, winners == 1, "two sends must have one winner")
	v := e.view(t, e.store, "actor-c", "C1")
	check(t, number(t, v, "revision") == 2 && v["custodian_unit"] == "A" && v["pending_transfer"] != nil, "pending send must not duplicate custody")
	exported := e.export(t, e.store, "actor-c", "C1")
	check(t, len(list(t, exported["transfers"])) == 1, "second pending transfer persisted")
}

func TestConcurrentDifferentCasesCannotOverspendGlobalRetainedBytes(t *testing.T) {
	e := newEnvironment(t, func(c *p.Caps) { c.MaxVersionBytes = 3; c.MaxCaseBytes = 16; c.MaxTotalBytes = 5 }, true)
	e.create(t, "C1")
	e.create(t, "C2")
	out := compete(t, e, [2]string{"actor-a", "actor-a"}, [2]p.Command{p.AppendDocumentCommand{CaseID: "C1", Key: "global-a", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{1, 2, 3}}, p.AppendDocumentCommand{CaseID: "C2", Key: "global-b", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{4, 5, 6}}})
	winners := 0
	for _, r := range out {
		if r.err == nil {
			winners++
		} else {
			errorCode(t, r.err, "BYTE_BUDGET", 422)
		}
	}
	check(t, winners == 1, "global capacity race accepted incompatible writes")
	total := 0
	versions := 0
	for _, id := range []string{"C1", "C2"} {
		exp := e.export(t, e.store, "actor-c", id)
		for _, row := range list(t, exp["document_versions"]) {
			total += number(t, mapValue(t, row), "size")
			versions++
		}
	}
	check(t, total == 3 && versions == 1, "global retained bytes must count committed history across cases")
}

func TestExportRemainsWholeOldSnapshotAcrossConcurrentCommit(t *testing.T) {
	e := newEnvironment(t, nil, true)
	seedPending(t, e)
	before := e.export(t, e.store, "actor-c", "C1")
	oldJSON, err := json.Marshal(before)
	noErr(t, err)
	trace := &observation{ready: make(chan struct{}), release: make(chan struct{})}
	reader, _ := e.newStore(t, trace, e.cfg)
	trace.enabled.Store(true)
	type answer struct {
		view p.ExportView
		err  error
	}
	done := make(chan answer, 1)
	go func() {
		view, err := reader.ExportCase(e.ctx, e.tokens["actor-c"], "C1", outputCap)
		done <- answer{view, err}
	}()
	defer trace.unblock()
	select {
	case <-trace.ready:
	case <-time.After(4 * time.Second):
		t.Fatal("no completed SELECT under observed RR+READONLY; no snapshot proof")
	}
	e.apply(t, e.store, "actor-b", p.AcceptCommand{CaseID: "C1", Key: "writer-ack", ExpectedRevision: 3, TransferID: "T1"})
	trace.unblock()
	var result answer
	select {
	case result = <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("reader did not finish after private trace barrier release")
	}
	noErr(t, result.err)
	actual, err := json.Marshal(object(t, result.view))
	noErr(t, err)
	check(t, bytes.Equal(actual, oldJSON), "export mixed precommit/postcommit case/events/transfers/versions")
	fresh, _ := e.newStore(t, nil, e.cfg)
	now := e.export(t, fresh, "actor-c", "C1")
	check(t, number(t, mapValue(t, now["case"]), "revision") == 4 && len(list(t, now["events"])) == 4, "new connection failed to observe writer commit")
}

func TestRealDatabaseMidTransactionAbortRollsBackAllVisibleValues(t *testing.T) {
	// This is DEFINITE PostgreSQL 23514 fault injection, NOT a broken-transport/COMMIT_UNKNOWN proof.
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	trace := &observation{}
	store, conn := e.newStore(t, trace, e.cfg)
	_, err := e.admin.Exec(e.ctx, `CREATE SCHEMA ptl_probe;
 CREATE FUNCTION ptl_probe.abort_second_write() RETURNS trigger LANGUAGE plpgsql AS $$
 DECLARE seen int;
 BEGIN
  IF current_setting('ptl_probe.fail',true)='on' THEN
   seen:=COALESCE(NULLIF(current_setting('ptl_probe.seen',true),''),'0')::int+1;
   PERFORM set_config('ptl_probe.seen',seen::text,true);
   IF seen=2 THEN RAISE EXCEPTION 'owned definite constraint fault' USING ERRCODE='23514'; END IF;
  END IF;
  RETURN NEW;
 END $$;`)
	noErr(t, err)
	for _, name := range e.tables(t) {
		_, err = e.admin.Exec(e.ctx, "CREATE TRIGGER ptl_owned_fault BEFORE INSERT OR UPDATE ON "+pgx.Identifier{"protocol_v1", name}.Sanitize()+" FOR EACH ROW EXECUTE FUNCTION ptl_probe.abort_second_write()")
		noErr(t, err)
	}
	_, err = conn.Exec(e.ctx, "SELECT set_config('ptl_probe.fail','on',false),set_config('ptl_probe.seen','0',false)")
	noErr(t, err)
	before := e.databaseValueSnapshot(t)
	_, err = store.Execute(e.ctx, e.tokens["actor-a"], p.AppendDocumentCommand{CaseID: "C1", Key: "fault", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{1, 0}})
	errorCode(t, err, "DB_FAILURE", 503)
	check(t, trace.fault23514.Load(), "intended real native SQL fault was not reached; cannot claim rollback")
	check(t, e.databaseValueSnapshot(t) == before, "definite failed transaction left revision/event/receipt/bytes/counters changed")
}

func TestRuntimeRoleCannotExecuteDDL(t *testing.T) {
	e := newEnvironment(t, nil, true)
	_, conn := e.newStore(t, nil, e.cfg)
	_, err := conn.Exec(e.ctx, "CREATE TABLE protocol_v1.unauthorized_object(id int)")
	var pe *pgconn.PgError
	check(t, errors.As(err, &pe) && pe.Code == "42501", "runtime role unexpectedly has DDL authority")
}
