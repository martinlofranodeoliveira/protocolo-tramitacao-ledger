// Independent Codex support tests authored from the final ABI/goldens before source observation.
package protocol_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
)

const outputCap = 2 << 20

var receiptKeys = strings.Fields("actor_id actor_unit case_id custodian_unit document_id document_sha256 document_size document_version event_seq manifest_sha256 operation pending_transfer_id revision schema transfer_id transfer_state")
var caseKeys = strings.Fields("case_id custodian_unit documents participants pending_transfer revision schema title")
var versionKeys = strings.Fields("document_id event_seq sha256 size version")
var transferKeys = strings.Fields("created_seq destination_unit kind manifest manifest_sha256 origin_unit reason return_of state terminal_seq transfer_id")
var eventKeys = strings.Fields("actor_id actor_unit custodian_unit document_id document_version event_seq operation pending_transfer_id reason revision transfer_id")

func check(t *testing.T, ok bool, why string) {
	t.Helper()
	if !ok {
		t.Fatal(why)
	}
}
func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error type %T; value deliberately not logged", err)
	}
}
func errorCode(t *testing.T, err error, code string, status int) {
	t.Helper()
	check(t, err != nil, "expected typed error")
	var actual *p.LedgerError
	check(t, errors.As(err, &actual), "expected LedgerError")
	check(t, fmt.Sprint(actual.Code) == code, "wrong closed error code")
	check(t, actual.HTTPStatus == status, "wrong closed HTTP status metadata")
	check(t, err.Error() == code, "Error() must contain only code")
}
func object(t *testing.T, value any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(value)
	noErr(t, err)
	var result map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	noErr(t, decoder.Decode(&result))
	return result
}
func parsedReceipt(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	check(t, len(raw) > 0 && len(raw) <= 16384, "receipt byte bound")
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value map[string]any
	noErr(t, decoder.Decode(&value))
	var extra any
	check(t, decoder.Decode(&extra) == io.EOF, "receipt trailing data")
	keys(t, value, receiptKeys)
	check(t, value["schema"] == "protocolo-receipt/1", "receipt schema")
	canonical, err := json.Marshal(value)
	noErr(t, err)
	canonical = append(canonical, '\n')
	check(t, bytes.Equal(raw, canonical), "receipt must be canonical sorted JSON + LF")
	return value
}
func keys(t *testing.T, value map[string]any, expected []string) {
	t.Helper()
	actual := make([]string, 0, len(value))
	for key := range value {
		actual = append(actual, key)
	}
	sort.Strings(actual)
	want := append([]string(nil), expected...)
	sort.Strings(want)
	check(t, reflect.DeepEqual(actual, want), "closed DTO key set differs")
}
func number(t *testing.T, value map[string]any, key string) int {
	t.Helper()
	n, ok := value[key].(json.Number)
	check(t, ok, "expected exact JSON integer")
	v, err := n.Int64()
	noErr(t, err)
	return int(v)
}
func list(t *testing.T, value any) []any {
	t.Helper()
	a, ok := value.([]any)
	check(t, ok, "expected non-null array")
	return a
}
func mapValue(t *testing.T, value any) map[string]any {
	t.Helper()
	a, ok := value.(map[string]any)
	check(t, ok, "expected object")
	return a
}
func digest(raw []byte) string { v := sha256.Sum256(raw); return hex.EncodeToString(v[:]) }
func ptr(s string) *string     { return &s }

type observation struct {
	enabled     atomic.Bool
	seenRR      atomic.Bool
	seenRO      atomic.Bool
	fault23514  atomic.Bool
	ready       chan struct{}
	release     chan struct{}
	once        sync.Once
	releaseOnce sync.Once
}
type traceKey struct{}

func (o *observation) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	sql := strings.ToLower(strings.TrimSpace(data.SQL))
	if o.enabled.Load() && (strings.HasPrefix(sql, "begin") || strings.HasPrefix(sql, "set")) {
		if strings.Contains(sql, "repeatable read") {
			o.seenRR.Store(true)
		}
		if strings.Contains(sql, "read only") || (strings.Contains(sql, "transaction_read_only") && (strings.Contains(sql, "true") || strings.Contains(sql, "on"))) {
			o.seenRO.Store(true)
		}
	}
	return context.WithValue(ctx, traceKey{}, sql)
}
func (o *observation) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	var pe *pgconn.PgError
	if errors.As(data.Err, &pe) && pe.Code == "23514" {
		o.fault23514.Store(true)
	}
	sql, _ := ctx.Value(traceKey{}).(string)
	if o.enabled.Load() && o.seenRR.Load() && o.seenRO.Load() && data.Err == nil && strings.HasPrefix(sql, "select") && o.ready != nil {
		o.once.Do(func() {
			close(o.ready)
			select {
			case <-o.release:
			case <-ctx.Done():
			}
		})
	}
}
func (o *observation) unblock() {
	if o.release != nil {
		o.releaseOnce.Do(func() { close(o.release) })
	}
}

type environment struct {
	ctx    context.Context
	admin  *pgx.Conn
	cfg    p.Config
	tokens map[string]string
	socket string
	role   string
	store  *p.Store
}

func connect(t *testing.T, ctx context.Context, socket, role string, trace *observation) *pgx.Conn {
	t.Helper()
	cfg, err := pgx.ParseConfig("host=" + socket + " user=" + role + " dbname=postgres sslmode=disable connect_timeout=2")
	noErr(t, err)
	cfg.Fallbacks = nil
	cfg.Password = ""
	if trace != nil {
		cfg.Tracer = trace
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	noErr(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = conn.Close(cleanup)
	})
	return conn
}
func newEnvironment(t *testing.T, adjust func(*p.Caps), initialize bool) *environment {
	t.Helper()
	check(t, os.Getuid() != 0, "run tests as UID1000 in qualified confined SDK")
	for _, name := range []string{"PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGSERVICE"} {
		t.Setenv(name, "")
	}
	t.Setenv("PGPASSFILE", os.DevNull)
	t.Setenv("PGSERVICEFILE", os.DevNull)
	root, err := os.MkdirTemp("/tmp", "ptl-test-")
	noErr(t, err)
	socket := filepath.Join(root, "s")
	noErr(t, os.Mkdir(socket, 0700))
	log, err := os.OpenFile(filepath.Join(root, "private-postgres.log"), os.O_CREATE|os.O_WRONLY, 0600)
	noErr(t, err)
	nativeEnv := []string{"PATH=/usr/lib/postgresql/17/bin:/usr/bin:/bin", "LANG=C", "LC_ALL=C", "TZ=UTC"}
	init := exec.Command("/usr/lib/postgresql/17/bin/initdb", "-D", filepath.Join(root, "db"), "-U", "lab", "-A", "trust", "--no-locale", "--encoding=UTF8")
	init.Env = nativeEnv
	init.Stdout = log
	init.Stderr = log
	noErr(t, init.Run())
	server := exec.Command("/usr/lib/postgresql/17/bin/postgres", "-D", filepath.Join(root, "db"), "-k", socket, "-c", "listen_addresses=", "-c", "shared_buffers=16MB", "-c", "max_connections=16", "-c", "fsync=on", "-c", "synchronous_commit=on")
	server.Env = nativeEnv
	server.Stdout = log
	server.Stderr = log
	noErr(t, server.Start())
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
		_ = os.RemoveAll(root)
	})
	deadline := time.Now().Add(8 * time.Second)
	for {
		probe := exec.Command("/usr/lib/postgresql/17/bin/pg_isready", "-h", socket, "-U", "lab", "-d", "postgres")
		probe.Env = nativeEnv
		if probe.Run() == nil {
			break
		}
		check(t, time.Now().Before(deadline), "owned PG failed readiness")
		time.Sleep(20 * time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	env := &environment{ctx: ctx, socket: socket, tokens: map[string]string{}}
	env.cfg = p.Config{Units: []string{"A", "B", "C", "X"}, Caps: p.DefaultCaps()}
	if adjust != nil {
		adjust(&env.cfg.Caps)
	}
	for _, actor := range []struct{ id, unit, role string }{{"actor-a", "A", "OPERATOR"}, {"actor-a2", "A", "OPERATOR"}, {"actor-b", "B", "OPERATOR"}, {"actor-c", "C", "OPERATOR"}, {"auditor-c", "C", "AUDITOR"}, {"outsider-x", "X", "OPERATOR"}} {
		raw := make([]byte, 32)
		_, err = rand.Read(raw)
		noErr(t, err)
		token := hex.EncodeToString(raw)
		env.tokens[actor.id] = token
		env.cfg.Credentials = append(env.cfg.Credentials, p.Credential{TokenSHA256: sha256.Sum256([]byte(token)), ActorID: actor.id, UnitID: actor.unit, Role: p.Role(actor.role)})
	}
	env.admin = connect(t, ctx, socket, "lab", nil)
	if !initialize {
		return env
	}
	noErr(t, p.InitializeNew(ctx, env.admin, env.cfg))
	rows, err := env.admin.Query(ctx, "SELECT rolname FROM pg_roles WHERE rolcanlogin AND NOT rolsuper AND NOT rolcreatedb AND NOT rolcreaterole AND NOT rolbypassrls AND has_schema_privilege(oid,'protocol_v1','USAGE') ORDER BY rolname")
	noErr(t, err)
	var roles []string
	for rows.Next() {
		var role string
		noErr(t, rows.Scan(&role))
		roles = append(roles, role)
	}
	noErr(t, rows.Err())
	rows.Close()
	check(t, len(roles) == 1, "expected exactly one bounded nonprivileged runtime LOGIN role")
	env.role = roles[0]
	env.store, _ = env.newStore(t, nil, env.cfg)
	return env
}
func (e *environment) newStore(t *testing.T, trace *observation, cfg p.Config) (*p.Store, *pgx.Conn) {
	t.Helper()
	conn := connect(t, e.ctx, e.socket, e.role, trace)
	store, err := p.NewStore(e.ctx, conn, cfg)
	noErr(t, err)
	return store, conn
}
func (e *environment) apply(t *testing.T, store *p.Store, actor string, cmd p.Command) p.MutationResult {
	t.Helper()
	result, err := store.Execute(e.ctx, e.tokens[actor], cmd)
	noErr(t, err)
	parsedReceipt(t, result.ReceiptJSON)
	e.noAuthMaterial(t, result.ReceiptJSON)
	return result
}
func (e *environment) noAuthMaterial(t *testing.T, raw []byte) {
	t.Helper()
	for _, token := range e.tokens {
		check(t, !bytes.Contains(raw, []byte(token)), "bearer leaked in output")
	}
	for _, c := range e.cfg.Credentials {
		for _, encoded := range []string{hex.EncodeToString(c.TokenSHA256[:]), base64.StdEncoding.EncodeToString(c.TokenSHA256[:])} {
			check(t, !bytes.Contains(raw, []byte(encoded)), "credential digest leaked in output")
		}
	}
}
func (e *environment) create(t *testing.T, id string) {
	t.Helper()
	e.apply(t, e.store, "actor-a", p.CreateCommand{CaseID: id, Key: "create", ExpectedRevision: 0, Title: "Processo sintetico", Participants: []string{"C", "A", "B"}})
}
func (e *environment) view(t *testing.T, store *p.Store, actor, id string) map[string]any {
	t.Helper()
	v, err := store.GetCase(e.ctx, e.tokens[actor], id, outputCap)
	noErr(t, err)
	raw, err := json.Marshal(v)
	noErr(t, err)
	e.noAuthMaterial(t, raw)
	obj := object(t, v)
	keys(t, obj, caseKeys)
	check(t, obj["schema"] == "protocolo-case/1", "case schema")
	list(t, obj["participants"])
	list(t, obj["documents"])
	return obj
}
func (e *environment) export(t *testing.T, store *p.Store, actor, id string) map[string]any {
	t.Helper()
	v, err := store.ExportCase(e.ctx, e.tokens[actor], id, outputCap)
	noErr(t, err)
	raw, err := json.Marshal(v)
	noErr(t, err)
	e.noAuthMaterial(t, raw)
	obj := object(t, v)
	keys(t, obj, strings.Fields("case document_versions events schema transfers"))
	check(t, obj["schema"] == "protocolo-export/1", "export schema")
	for _, v := range list(t, obj["events"]) {
		keys(t, mapValue(t, v), eventKeys)
	}
	for _, v := range list(t, obj["transfers"]) {
		tv := mapValue(t, v)
		keys(t, tv, transferKeys)
		for _, ref := range list(t, tv["manifest"]) {
			keys(t, mapValue(t, ref), strings.Fields("document_id sha256 size version"))
		}
	}
	for _, v := range list(t, obj["document_versions"]) {
		keys(t, mapValue(t, v), versionKeys)
	}
	return obj
}
func (e *environment) tables(t *testing.T) []string {
	t.Helper()
	rows, err := e.admin.Query(e.ctx, "SELECT tablename FROM pg_tables WHERE schemaname='protocol_v1' ORDER BY tablename")
	noErr(t, err)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		noErr(t, rows.Scan(&name))
		names = append(names, name)
	}
	noErr(t, rows.Err())
	check(t, len(names) > 0, "native protocol tables absent")
	return names
}
func (e *environment) databaseValueSnapshot(t *testing.T) [32]byte {
	t.Helper()
	hash := sha256.New()
	for _, name := range e.tables(t) {
		_, _ = fmt.Fprintf(hash, "table:%d:%s\n", len(name), name)
		query := "SELECT to_jsonb(t)::text FROM " + pgx.Identifier{"protocol_v1", name}.Sanitize() + " AS t ORDER BY 1"
		rows, err := e.admin.Query(e.ctx, query)
		noErr(t, err)
		for rows.Next() {
			var row string
			noErr(t, rows.Scan(&row))
			for _, token := range e.tokens {
				check(t, !strings.Contains(row, token) && !strings.Contains(row, hex.EncodeToString([]byte(token))) && !strings.Contains(row, base64.StdEncoding.EncodeToString([]byte(token))), "raw bearer persisted in DB")
			}
			_, _ = fmt.Fprintf(hash, "row:%d:", len(row))
			_, _ = io.WriteString(hash, row)
		}
		noErr(t, rows.Err())
		rows.Close()
	}
	var sum [32]byte
	copy(sum[:], hash.Sum(nil))
	return sum
}
func cloneConfig(c p.Config) p.Config {
	c.Units = append([]string(nil), c.Units...)
	c.Credentials = append([]p.Credential(nil), c.Credentials...)
	return c
}
func changeStringSlice(t *testing.T, ptr any, wire string) {
	t.Helper()
	v := reflect.ValueOf(ptr).Elem()
	check(t, v.Kind() == reflect.Struct, "expected closed struct DTO")
	for i := 0; i < v.NumField(); i++ {
		if strings.Split(v.Type().Field(i).Tag.Get("json"), ",")[0] == wire {
			f := v.Field(i)
			check(t, f.Kind() == reflect.Slice && f.Len() > 0 && f.Index(0).CanSet(), "mutable detached slice fixture missing")
			f.Index(0).SetString("X")
			return
		}
	}
	t.Fatal("DTO json field missing")
}
