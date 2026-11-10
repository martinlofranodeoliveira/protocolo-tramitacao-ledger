package httpservice_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/httpservice"
)

func TestTCPHTTPKernelLifecycleAndOldReplay(t *testing.T) {
	e := newLab(t, 2)
	res, body := e.request(t, "POST", "/v1/cases", "a", createBody("C1", "create"), nil)
	require(t, res.StatusCode == 200, "create")
	e.receipt(t, "C1", "a", "create", body)
	appendHeaders := map[string]string{"Content-Type": "application/octet-stream", "X-Protocolo-Expected-Revision": "1", "X-Protocolo-Key": "v1"}
	res, oldDoc := e.request(t, "POST", "/v1/cases/C1/documents/D1/versions", "a", []byte{65, 0, 10}, appendHeaders)
	require(t, res.StatusCode == 200, "append v1")
	e.receipt(t, "C1", "a", "v1", oldDoc)
	appendHeaders["X-Protocolo-Expected-Revision"] = "2"
	appendHeaders["X-Protocolo-Key"] = "v2"
	res, body = e.request(t, "POST", "/v1/cases/C1/documents/D1/versions", "a", []byte{}, appendHeaders)
	require(t, res.StatusCode == 200, "empty v2")
	e.receipt(t, "C1", "a", "v2", body)
	send := []byte(`{"transfer_id":"T1","destination_unit":"B","kind":"FORWARD","return_of":null,"reason":null,"expected_revision":3,"key":"send"}`)
	res, oldSend := e.request(t, "POST", "/v1/cases/C1/transfers", "a", send, nil)
	require(t, res.StatusCode == 200, "send")
	e.receipt(t, "C1", "a", "send", oldSend)
	res, body = e.request(t, "GET", "/v1/cases/C1", "b", nil, nil)
	v := asObject(t, body)
	require(t, res.StatusCode == 200 && v["custodian_unit"] == "A" && v["pending_transfer"] != nil, "send must retain origin custody")
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers/T1/accept", "c", []byte(`{"expected_revision":4,"key":"wrong-dest"}`), nil)
	expectError(t, res, body, 403, "DESTINATION_AUTHORITY")
	appendHeaders["X-Protocolo-Expected-Revision"] = "4"
	appendHeaders["X-Protocolo-Key"] = "pending"
	res, body = e.request(t, "POST", "/v1/cases/C1/documents/D1/versions", "a", []byte{66}, appendHeaders)
	expectError(t, res, body, 409, "DOCUMENT_PENDING")
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers/T1/accept", "b", []byte(`{"expected_revision":4,"key":"accept"}`), nil)
	require(t, res.StatusCode == 200, "accept")
	e.receipt(t, "C1", "b", "accept", body)
	res, body = e.request(t, "GET", "/v1/cases/C1", "a", nil, nil)
	v = asObject(t, body)
	require(t, res.StatusCode == 200 && v["custodian_unit"] == "B" && v["pending_transfer"] == nil, "accept changes custody atomically")
	appendHeaders["X-Protocolo-Expected-Revision"] = "1"
	appendHeaders["X-Protocolo-Key"] = "v1"
	res, body = e.request(t, "POST", "/v1/cases/C1/documents/D1/versions", "a", []byte{65, 0, 10}, appendHeaders)
	require(t, res.StatusCode == 200 && bytes.Equal(body, oldDoc), "old document replay after loss of custody")
	require(t, e.count(t, "C1") == 5, "replay added event")
	res, body = e.request(t, "POST", "/v1/cases/C1/documents/D1/versions", "a", []byte{66, 0, 10}, appendHeaders)
	expectError(t, res, body, 409, "KEY_CONFLICT")
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers/T1/cancel", "audit", []byte(`{"expected_revision":5,"key":"audit"}`), nil)
	expectError(t, res, body, 403, "READ_ONLY")
	ret := []byte(`{"transfer_id":"T2","destination_unit":"A","kind":"RETURN","return_of":"T1","reason":"Devolução sintética","expected_revision":5,"key":"return"}`)
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers", "b", ret, nil)
	require(t, res.StatusCode == 200, "return")
	e.receipt(t, "C1", "b", "return", body)
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers/T2/accept", "a", []byte(`{"expected_revision":6,"key":"accept-return"}`), nil)
	require(t, res.StatusCode == 200, "accept return")
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers", "a", send, nil)
	require(t, res.StatusCode == 200 && bytes.Equal(body, oldSend), "old SEND receipt must remain byte-identical at revision7")
	require(t, e.count(t, "C1") == 7, "old send replay added event")
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers", "a", []byte(`{"transfer_id":"T3","destination_unit":"B","kind":"FORWARD","return_of":null,"reason":null,"expected_revision":7,"key":"send3"}`), nil)
	require(t, res.StatusCode == 200, "second forward for cancel")
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers/T3/cancel", "a", []byte(`{"expected_revision":8,"key":"cancel3"}`), nil)
	require(t, res.StatusCode == 200, "cancel success")
	e.receipt(t, "C1", "a", "cancel3", body)
	res, body = e.request(t, "POST", "/v1/cases/C1/transfers", "a", send, nil)
	require(t, res.StatusCode == 200 && bytes.Equal(body, oldSend) && e.count(t, "C1") == 9, "old SEND receipt must remain identical at revision9")
	for version, want := range map[string][]byte{"1": {65, 0, 10}, "2": {}} {
		res, body = e.request(t, "GET", "/v1/cases/C1/documents/D1/versions/"+version+"/content", "audit", nil, nil)
		require(t, res.StatusCode == 200 && bytes.Equal(body, want) && res.Header.Get("Content-Type") == "application/octet-stream", "historical NUL/empty download")
	}
	res, body = e.request(t, "GET", "/v1/cases/C1/export", "audit", nil, nil)
	ex := asObject(t, body)
	require(t, res.StatusCode == 200 && len(ex["events"].([]any)) == 9 && len(ex["document_versions"].([]any)) == 2, "complete export")
	res, body = e.request(t, "GET", "/v1/cases/C1", "x", nil, nil)
	expectError(t, res, body, 404, "NOT_FOUND")
	notFound := append([]byte(nil), body...)
	for _, path := range []string{"/v1/cases/Absent", "/v1/cases/C1/documents/D1/versions/1/content"} {
		res, body = e.request(t, "GET", path, "x", nil, nil)
		expectError(t, res, body, 404, "NOT_FOUND")
		require(t, bytes.Equal(body, notFound), "outsider bodies differ")
	}
	res, body = e.request(t, "POST", "/v1/cases", "", []byte("{"), nil)
	expectError(t, res, body, 401, "UNAUTHENTICATED")
}

func TestTCPHTTPBytesCapsAndCanonicalFrames(t *testing.T) {
	e := newLab(t, 1)
	res, body := e.request(t, "POST", "/v1/cases", "a", createBody("C1", "create"), nil)
	require(t, res.StatusCode == 200, "create")
	res, body = e.request(t, "GET", "/v1/cases/C1", "a", nil, nil)
	require(t, res.StatusCode == 200 && body[len(body)-1] == '\n', "full case frame")
	n := len(body)
	res, exact := e.request(t, "GET", "/v1/cases/C1", "a", nil, map[string]string{"X-Protocolo-Max-Output-Bytes": strconv.Itoa(n)})
	require(t, res.StatusCode == 200 && bytes.Equal(exact, body), "exact output LF cap")
	for _, cap := range []string{"0", strconv.Itoa(n - 1)} {
		res, body = e.request(t, "GET", "/v1/cases/C1", "a", nil, map[string]string{"X-Protocolo-Max-Output-Bytes": cap})
		expectError(t, res, body, 422, "OUTPUT_BYTES")
	}
	res, body = e.request(t, "GET", "/v1/cases/C1", "x", nil, map[string]string{"X-Protocolo-Max-Output-Bytes": "0"})
	expectError(t, res, body, 404, "NOT_FOUND")
	base := createBody("C2", "create2")
	padded := append(append([]byte(nil), base...), bytes.Repeat([]byte{' '}, 16384-len(base))...)
	res, body = e.request(t, "POST", "/v1/cases", "a", padded, nil)
	require(t, res.StatusCode == 200, "exact JSON byte cap")
	res, body = e.request(t, "POST", "/v1/cases", "a", append(padded, ' '), nil)
	expectError(t, res, body, 413, "INPUT_BYTES")
	headers := map[string]string{"Content-Type": "application/octet-stream", "X-Protocolo-Expected-Revision": "1", "X-Protocolo-Key": "large"}
	res, body = e.request(t, "POST", "/v1/cases/C1/documents/D1/versions", "a", make([]byte, 262144), headers)
	require(t, res.StatusCode == 200, "exact binary cap")
	headers["X-Protocolo-Expected-Revision"] = "2"
	headers["X-Protocolo-Key"] = "overflow"
	res, body = e.request(t, "POST", "/v1/cases/C1/documents/D1/versions", "a", make([]byte, 262145), headers)
	expectError(t, res, body, 413, "INPUT_BYTES")
	require(t, e.count(t, "C1") == 2, "oversize wrote state")
	res, body = e.request(t, "POST", "/v1/cases", "a", []byte(`{"case_id":"C3","title":"\ud800","participants":["A","B"],"expected_revision":0,"key":"bad"}`), nil)
	expectError(t, res, body, 400, "SCHEMA")
	res, body = e.request(t, "GET", "/v1/cases/C1/", "a", nil, nil)
	expectError(t, res, body, 404, "NOT_FOUND")
	require(t, res.Header.Get("Location") == "", "unexpected mux redirect")
}

func rawRequest(t *testing.T, e *lab, raw string) (*http.Response, []byte) {
	t.Helper()
	conn, err := net.DialTimeout("tcp4", strings.TrimPrefix(e.url, "http://"), 2*time.Second)
	ok(t, err)
	defer conn.Close()
	ok(t, conn.SetDeadline(time.Now().Add(9*time.Second)))
	_, err = io.WriteString(conn, raw)
	ok(t, err)
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	ok(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 2097153))
	ok(t, err)
	return res, body
}
func TestRealTCPRawHeaderObservability(t *testing.T) {
	e := newLab(t, 1)
	res, _ := e.request(t, "POST", "/v1/cases", "a", createBody("C1", "create"), nil)
	require(t, res.StatusCode == 200, "create")
	base := "GET /v1/cases/C1 HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: \tBearer " + e.tokens["a"] + " \t\r\nX-Protocolo-Max-Output-Bytes: \t0 \t\r\nContent-Length: 0\r\n"
	res, body := rawRequest(t, e, base+"Content-Length: 0\r\n\r\n")
	expectError(t, res, body, 422, "OUTPUT_BYTES")
	res, body = rawRequest(t, e, base+"Authorization: Bearer "+e.tokens["a"]+"\r\n\r\n")
	expectError(t, res, body, 401, "UNAUTHENTICATED")
	res, body = rawRequest(t, e, "GET /v1/cases/C1 HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 1\r\nTransfer-Encoding: identity\r\n\r\nx")
	require(t, res.StatusCode != 200, "transport malformed request succeeded")
	require(t, e.count(t, "C1") == 1, "raw header refusal mutated state")
	t.Log("Real TCP observed semantic OWS acceptance/identical CL normalization; exposed duplicate Authorization401. Framing rejection is not claimed canonical handler JSON.")
}

func TestApplicationAcknowledgementNotConsumedAndExactRetry(t *testing.T) {
	e := newLab(t, 1)
	b := createBody("ACK", "ack-create")
	conn, err := net.DialTimeout("tcp4", strings.TrimPrefix(e.url, "http://"), 2*time.Second)
	ok(t, err)
	defer conn.Close()
	_, err = fmt.Fprintf(conn, "POST /v1/cases HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", e.tokens["a"], len(b), b)
	ok(t, err)
	deadline := time.Now().Add(5 * time.Second)
	for e.count(t, "ACK") == 0 {
		require(t, time.Now().Before(deadline), "committed receipt observation deadline")
		time.Sleep(10 * time.Millisecond)
	}
	var saved []byte
	ok(t, e.admin.QueryRow(e.ctx, "SELECT receipt_json FROM protocol_v1.receipts WHERE case_id='ACK'").Scan(&saved))
	ok(t, conn.Close())
	res, body := e.request(t, "POST", "/v1/cases", "a", b, nil)
	require(t, res.StatusCode == 200 && bytes.Equal(body, saved) && e.count(t, "ACK") == 1, "retry after unconsumed response changed receipt/state")
	t.Log("Application response deliberately unread after independent committed SQL observation; not packet-loss, COMMIT failure or ambiguous-commit proof.")
}

func TestEightRuntimeConnectionsDeadlinesAndExplicitNewOwner(t *testing.T) {
	e := newLab(t, 8)
	_, err := httpservice.New(e.ctx, e.cfg, append(append([]*pgx.Conn(nil), e.conns...), e.conns[0]))
	require(t, err != nil, "ninth owned connection admitted")
	tx, err := e.admin.Begin(e.ctx)
	ok(t, err)
	_, err = tx.Exec(e.ctx, "SELECT id FROM protocol_v1.global_state WHERE id=1 FOR UPDATE")
	ok(t, err)
	var wg sync.WaitGroup
	results := make(chan int, 9)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, body := e.request(t, "POST", "/v1/cases", "a", createBody(fmt.Sprintf("C%d", i), fmt.Sprintf("k%d", i)), nil)
			expectError(t, res, body, 503, "DB_BUSY")
			results <- res.StatusCode
		}(i)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		var n int
		ok(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename='protocol_runtime' AND wait_event_type='Lock'").Scan(&n))
		if n == 8 {
			break
		}
		require(t, time.Now().Before(deadline), "eight backend waiters were not established")
		time.Sleep(10 * time.Millisecond)
	}
	var n int
	ok(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename='protocol_runtime'").Scan(&n))
	require(t, n == 8, "runtime pool opened extra connection")
	wg.Add(1)
	go func() {
		defer wg.Done()
		res, body := e.request(t, "POST", "/v1/cases", "a", createBody("Ninth", "ninth"), nil)
		expectError(t, res, body, 503, "DB_BUSY")
		results <- res.StatusCode
	}()
	wg.Wait()
	close(results)
	require(t, len(results) == 9, "not all requests reached bounded refusal")
	ok(t, tx.Rollback(e.ctx))
	require(t, e.count(t, "Ninth") == 0, "deadline yielded partial mutation")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ok(t, e.service.Close(ctx))
	for _, c := range e.conns {
		require(t, c.IsClosed(), "owned connection leaked at close")
	}
	e.start(t, 1)
	res, body := e.request(t, "POST", "/v1/cases", "a", createBody("Fresh", "new-command"), nil)
	require(t, res.StatusCode == 200, "explicit new owner failed")
	e.receipt(t, "Fresh", "a", "new-command", body)
	t.Log("Eight PG backend lock waiters independently observed; ninth connection rejected; deadlines returned closed503, explicit newly connected owner executes a distinct command without SQL/command retry.")
}

func TestCompromisedConnectionDiscardAndClose(t *testing.T) {
	e := newLab(t, 1)
	pid := e.conns[0].PgConn().PID()
	var killed bool
	ok(t, e.admin.QueryRow(e.ctx, "SELECT pg_terminate_backend($1)", pid).Scan(&killed))
	require(t, killed, "owned backend termination")
	res, body := e.request(t, "GET", "/v1/cases/Absent", "a", nil, nil)
	expectError(t, res, body, 503, "DB_FAILURE")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ok(t, e.service.Close(ctx))
	require(t, e.conns[0].IsClosed(), "compromised connection retained")
	var n int
	ok(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename='protocol_runtime'").Scan(&n))
	require(t, n == 0, "service silently reconnected")
}

func TestRealTCPStalledOversizeCleanupDeadline(t *testing.T) {
	e := newLab(t, 1)
	started := time.Now()
	raw := "POST /v1/cases/C1/documents/D1/versions HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer " + e.tokens["a"] + "\r\nContent-Type: application/octet-stream\r\nX-Protocolo-Expected-Revision: 1\r\nX-Protocolo-Key: stalled\r\nContent-Length: 262145\r\n\r\n"
	res, body := rawRequest(t, e, raw)
	expectError(t, res, body, 413, "INPUT_BYTES")
	require(t, time.Since(started) < 8*time.Second, "stalled cleanup exceeded native deadline allowance")
	require(t, e.count(t, "C1") == 0, "stalled body mutated kernel")
	t.Log("Real TCP oversized declared body never sent; bounded discard stopped at read deadline and complete413 remained observable. No raw-zero-read or universal latency guarantee.")
}

func TestCloseCancelsActualBlockedRequestAndReleasesConnection(t *testing.T) {
	e := newLab(t, 1)
	tx, err := e.admin.Begin(e.ctx)
	ok(t, err)
	_, err = tx.Exec(e.ctx, "SELECT id FROM protocol_v1.global_state WHERE id=1 FOR UPDATE")
	ok(t, err)
	result := make(chan int, 1)
	go func() {
		r, err := http.NewRequest("POST", e.url+"/v1/cases", bytes.NewReader(createBody("Closed", "closed-command")))
		if err != nil {
			result <- 0
			return
		}
		r.Header.Set("Authorization", "Bearer "+e.tokens["a"])
		r.Header.Set("Content-Type", "application/json")
		res, err := e.client.Do(r)
		if err != nil {
			result <- 0
			return
		}
		defer res.Body.Close()
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 16385))
		result <- res.StatusCode
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		var n int
		ok(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM pg_stat_activity WHERE usename='protocol_runtime' AND wait_event_type='Lock'").Scan(&n))
		if n == 1 {
			break
		}
		require(t, time.Now().Before(deadline), "request did not reach independent PG lock barrier")
		time.Sleep(10 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ok(t, e.service.Close(ctx))
	require(t, e.conns[0].IsClosed(), "active owned connection not closed")
	select {
	case status := <-result:
		require(t, status != 200, "shutdown fabricated HTTP success")
	case <-time.After(2 * time.Second):
		t.Fatal("HTTP client did not terminate after service Close")
	}
	ok(t, tx.Rollback(e.ctx))
	require(t, e.count(t, "Closed") == 0, "pre-write blocked request mutated state on Close")
	t.Log("Close cancelled actual PG lock-blocked request, completed owned connection cleanup and ended TCP client without success; no COMMIT-boundary failure claim.")
}
