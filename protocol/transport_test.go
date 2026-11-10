// Codex supplemental tests authored AFTER model-source ingestion. A controlled
// Unix-stream proxy drops a real PG COMMIT response, not a fake pgx connection.
package protocol_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type commitCut struct {
	enabled  atomic.Bool
	cutting  atomic.Bool
	observed chan bool
}

func pgFrame(r io.Reader, tagged bool) (byte, []byte, error) {
	var tag [1]byte
	if tagged {
		if _, err := io.ReadFull(r, tag[:]); err != nil {
			return 0, nil, err
		}
	}
	var size [4]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(size[:])
	if n < 4 || n > 1<<20 {
		return 0, nil, io.ErrUnexpectedEOF
	}
	payload := make([]byte, int(n)-4)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	out := make([]byte, 0, int(n)+1)
	if tagged {
		out = append(out, tag[0])
	}
	out = append(out, size[:]...)
	out = append(out, payload...)
	return tag[0], out, nil
}
func proxyCommitConnection(t *testing.T, e *environment, role string) (*pgx.Conn, *commitCut) {
	t.Helper()
	cut := &commitCut{observed: make(chan bool, 1)}
	cfg, err := pgx.ParseConfig("host=" + e.socket + " user=" + role + " dbname=postgres sslmode=disable connect_timeout=2")
	noErr(t, err)
	cfg.Fallbacks = nil
	cfg.Password = ""
	cfg.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		upstream, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		app, proxy := net.Pipe()
		go func() {
			defer upstream.Close()
			defer proxy.Close()
			_, startup, err := pgFrame(proxy, false)
			if err != nil {
				return
			}
			if _, err = io.Copy(upstream, bytes.NewReader(startup)); err != nil {
				return
			}
			for {
				tag, frame, err := pgFrame(proxy, true)
				if err != nil {
					return
				}
				if tag == 'Q' && cut.enabled.Load() && strings.EqualFold(strings.TrimSpace(strings.TrimSuffix(string(frame[5:]), "\x00")), "commit") {
					cut.cutting.Store(true)
				}
				if _, err = io.Copy(upstream, bytes.NewReader(frame)); err != nil {
					return
				}
			}
		}()
		go func() {
			defer upstream.Close()
			defer proxy.Close()
			confirmed := false
			for {
				tag, frame, err := pgFrame(upstream, true)
				if err != nil {
					return
				}
				if cut.cutting.Load() {
					if tag == 'C' && string(frame[5:]) == "COMMIT\x00" {
						confirmed = true
					}
					if tag == 'Z' {
						cut.observed <- confirmed
						return
					}
					continue
				}
				if _, err = io.Copy(proxy, bytes.NewReader(frame)); err != nil {
					return
				}
			}
		}()
		return app, nil
	}
	conn, err := pgx.ConnectConfig(e.ctx, cfg)
	noErr(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = conn.Close(ctx)
	})
	return conn, cut
}
func observedRealCommit(t *testing.T, c *commitCut) {
	t.Helper()
	select {
	case yes := <-c.observed:
		check(t, yes, "proxy did not observe real COMMIT CommandComplete before drop")
	case <-time.After(3 * time.Second):
		t.Fatal("controlled proxy did not reach COMMIT response")
	}
}
func TestBootstrapDroppedConfirmedCommitResponseMustBeUnknown(t *testing.T) {
	e := newEnvironment(t, nil, false)
	conn, cut := proxyCommitConnection(t, e, "lab")
	cut.enabled.Store(true)
	err := p.InitializeNew(e.ctx, conn, e.cfg)
	observedRealCommit(t, cut)
	var n int
	noErr(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM protocol_v1.protocol_meta").Scan(&n))
	check(t, n == 1, "separate real connection did not observe committed bootstrap")
	var le *p.LedgerError
	check(t, errors.As(err, &le), "expected typed bootstrap transport error")
	t.Log("closed bootstrap error after dropped real committed response:", le.Code)
	errorCode(t, err, "COMMIT_UNKNOWN", 503)
}
func TestMutationDroppedConfirmedCommitResponseReplaysOriginal(t *testing.T) {
	e := newEnvironment(t, nil, true)
	conn, cut := proxyCommitConnection(t, e, e.role)
	store, err := p.NewStore(e.ctx, conn, e.cfg)
	noErr(t, err)
	cut.enabled.Store(true)
	cmd := p.CreateCommand{CaseID: "C1", Key: "transport-create", ExpectedRevision: 0, Title: "synthetic", Participants: []string{"A", "B", "C"}}
	result, err := store.Execute(e.ctx, e.tokens["actor-a"], cmd)
	observedRealCommit(t, cut)
	errorCode(t, err, "COMMIT_UNKNOWN", 503)
	check(t, len(result.ReceiptJSON) == 0, "unknown commit exposed receipt prefix")
	fresh, _ := e.newStore(t, nil, e.cfg)
	replay := e.apply(t, fresh, "actor-a", cmd)
	check(t, replay.Replayed, "confirmed server commit was not recoverable by exact key")
	view := e.view(t, fresh, "actor-a", "C1")
	check(t, number(t, view, "revision") == 1, "unknown outcome retry applied a second mutation")
}
func TestRuntimeAppendOnlyGrantsAndAdminDocumentTrigger(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: "doc", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{1, 0}})
	_, conn := e.newStore(t, nil, e.cfg)
	before := e.databaseValueSnapshot(t)
	for _, q := range []string{
		`UPDATE protocol_v1.document_versions SET content=content`, `DELETE FROM protocol_v1.document_versions`,
		`UPDATE protocol_v1.case_participants SET unit_id=unit_id`, `DELETE FROM protocol_v1.case_participants`,
		`UPDATE protocol_v1.events SET revision=revision`, `DELETE FROM protocol_v1.events`,
		`UPDATE protocol_v1.receipts SET receipt_json=receipt_json`, `DELETE FROM protocol_v1.receipts`,
		`UPDATE protocol_v1.credentials SET actor_id=actor_id`, `UPDATE protocol_v1.units SET unit_id=unit_id`,
		`UPDATE protocol_v1.protocol_meta SET schema_version=1`, `CREATE TEMP TABLE unauthorized_temp(id int)`,
	} {
		_, err := conn.Exec(e.ctx, q)
		var pe *pgconn.PgError
		check(t, errors.As(err, &pe) && pe.Code == "42501", "runtime grant allowed forbidden change")
	}
	_, err := e.admin.Exec(e.ctx, `UPDATE protocol_v1.document_versions SET content=content`)
	var pe *pgconn.PgError
	check(t, errors.As(err, &pe) && pe.Code == "23514", "real immutable document trigger not reached")
	check(t, e.databaseValueSnapshot(t) == before, "forbidden writes changed stored values")
}
