// Original HTTP test support. The fixed owned-PG startup procedure is adapted
// with attribution from Nim/Codex protocol/harness_test.go SHA9ea1e4cc... .
// No *_test package is imported, and the product service cannot launch processes.
package httpservice_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/httpservice"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
)

type lab struct {
	ctx     context.Context
	admin   *pgx.Conn
	cfg     p.Config
	tokens  map[string]string
	socket  string
	conns   []*pgx.Conn
	service *httpservice.Service
	url     string
	client  *http.Client
}

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error type %T; details deliberately not logged", err)
	}
}
func require(t *testing.T, yes bool, why string) {
	t.Helper()
	if !yes {
		t.Fatal(why)
	}
}
func connect(t *testing.T, ctx context.Context, socket, role string) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig("host=" + socket + " user=" + role + " dbname=postgres sslmode=disable connect_timeout=2")
	ok(t, err)
	cfg.Fallbacks = nil
	cfg.Password = ""
	c, err := pgx.ConnectConfig(ctx, cfg)
	ok(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	return c
}
func newLab(t *testing.T, count int) *lab {
	t.Helper()
	require(t, os.Getuid() == 1000, "qualified UID1000 required")
	for _, n := range []string{"PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGSERVICE"} {
		t.Setenv(n, "")
	}
	t.Setenv("PGPASSFILE", os.DevNull)
	t.Setenv("PGSERVICEFILE", os.DevNull)
	dir, err := os.MkdirTemp("/tmp", "ptl-http-")
	ok(t, err)
	socket := filepath.Join(dir, "s")
	ok(t, os.Mkdir(socket, 0700))
	log, err := os.OpenFile(filepath.Join(dir, "pg-private.log"), os.O_CREATE|os.O_WRONLY, 0600)
	ok(t, err)
	env := []string{"PATH=/usr/lib/postgresql/17/bin:/usr/bin:/bin", "LANG=C", "LC_ALL=C", "TZ=UTC"}
	init := exec.Command("/usr/lib/postgresql/17/bin/initdb", "-D", filepath.Join(dir, "db"), "-U", "lab", "-A", "trust", "--no-locale", "--encoding=UTF8")
	init.Env = env
	init.Stdout = log
	init.Stderr = log
	ok(t, init.Run())
	server := exec.Command("/usr/lib/postgresql/17/bin/postgres", "-D", filepath.Join(dir, "db"), "-k", socket, "-c", "listen_addresses=", "-c", "shared_buffers=16MB", "-c", "max_connections=16", "-c", "fsync=on", "-c", "synchronous_commit=on")
	server.Env = env
	server.Stdout = log
	server.Stderr = log
	ok(t, server.Start())
	stopped := make(chan struct{})
	go func() { _ = server.Wait(); close(stopped) }()
	t.Cleanup(func() {
		_ = server.Process.Signal(syscall.SIGTERM)
		select {
		case <-stopped:
		case <-time.After(3 * time.Second):
			_ = server.Process.Kill()
			<-stopped
		}
		_ = log.Close()
		_ = os.RemoveAll(dir)
	})
	deadline := time.Now().Add(8 * time.Second)
	for {
		probe := exec.Command("/usr/lib/postgresql/17/bin/pg_isready", "-h", socket, "-U", "lab", "-d", "postgres")
		probe.Env = env
		if probe.Run() == nil {
			break
		}
		require(t, time.Now().Before(deadline), "PG startup deadline")
		time.Sleep(20 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	e := &lab{ctx: ctx, socket: socket, tokens: map[string]string{}, cfg: p.Config{Units: []string{"A", "B", "C", "X"}, Caps: p.DefaultCaps()}}
	for _, a := range []struct {
		actor, unit string
		role        p.Role
	}{{"a", "A", p.RoleOperator}, {"b", "B", p.RoleOperator}, {"c", "C", p.RoleOperator}, {"audit", "C", p.RoleAuditor}, {"x", "X", p.RoleOperator}} {
		var raw [32]byte
		_, err = rand.Read(raw[:])
		ok(t, err)
		token := hex.EncodeToString(raw[:])
		e.tokens[a.actor] = token
		e.cfg.Credentials = append(e.cfg.Credentials, p.Credential{TokenSHA256: sha256.Sum256([]byte(token)), ActorID: a.actor, UnitID: a.unit, Role: a.role})
	}
	e.admin = connect(t, ctx, socket, "lab")
	ok(t, p.InitializeNew(ctx, e.admin, e.cfg))
	e.start(t, count)
	return e
}
func (e *lab) start(t *testing.T, count int) {
	t.Helper()
	e.conns = nil
	for i := 0; i < count; i++ {
		e.conns = append(e.conns, connect(t, e.ctx, e.socket, "protocol_runtime"))
	}
	var err error
	e.service, err = httpservice.New(e.ctx, e.cfg, e.conns)
	ok(t, err)
	e.url, err = e.service.Start()
	ok(t, err)
	require(t, strings.HasPrefix(e.url, "http://127.0.0.1:"), "listener must be IPv4 loopback")
	svc := e.service
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		ok(t, svc.Close(ctx))
	})
	transport := &http.Transport{Proxy: nil, DisableKeepAlives: true, ForceAttemptHTTP2: false}
	e.client = &http.Client{Transport: transport, Timeout: 12 * time.Second}
	t.Cleanup(transport.CloseIdleConnections)
}
func (e *lab) request(t *testing.T, method, path, actor string, body []byte, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	r, err := http.NewRequest(method, e.url+path, bytes.NewReader(body))
	ok(t, err)
	if actor != "" {
		r.Header.Set("Authorization", "Bearer "+e.tokens[actor])
	}
	if method == "POST" {
		r.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	res, err := e.client.Do(r)
	ok(t, err)
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, 2097153))
	ok(t, err)
	require(t, len(b) <= 2097152, "response bound")
	for _, token := range e.tokens {
		require(t, !bytes.Contains(b, []byte(token)), "bearer leaked in HTTP body")
	}
	return res, b
}
func asObject(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var v map[string]any
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	ok(t, d.Decode(&v))
	return v
}
func expectError(t *testing.T, res *http.Response, b []byte, status int, code string) {
	t.Helper()
	want := `{"complete":false,"reason":"` + code + `","schema":"protocolo-error/1"}` + "\n"
	require(t, res.StatusCode == status, "wrong closed HTTP status")
	require(t, string(b) == want, "wrong complete closed error bytes")
	require(t, res.Header.Get("Content-Type") == "application/json; charset=utf-8", "error content type")
}
func (e *lab) receipt(t *testing.T, caseID, actor, key string, b []byte) {
	t.Helper()
	var raw []byte
	ok(t, e.admin.QueryRow(e.ctx, "SELECT receipt_json FROM protocol_v1.receipts WHERE case_id=$1 AND actor_id=$2 AND idempotency_key=$3", caseID, actor, key).Scan(&raw))
	require(t, bytes.Equal(raw, b), "HTTP receipt differs from committed kernel bytes")
}
func (e *lab) count(t *testing.T, caseID string) int {
	t.Helper()
	var n int
	ok(t, e.admin.QueryRow(e.ctx, "SELECT count(*) FROM protocol_v1.events WHERE case_id=$1", caseID).Scan(&n))
	return n
}
func createBody(id, key string) []byte {
	return []byte(`{"case_id":"` + id + `","title":"Processo sintético","participants":["A","B","C"],"expected_revision":0,"key":"` + key + `"}`)
}
