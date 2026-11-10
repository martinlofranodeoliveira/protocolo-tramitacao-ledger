// Package httpservice is original Codex support for the frozen kernel ABI.
// It owns only pre-opened runtime connections and a private loopback listener.
package httpservice

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/admission"
	"github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
)

type slot struct {
	conn  *pgx.Conn
	store *protocol.Store
}
type Service struct {
	parser           *admission.Parser
	pool             chan slot
	mu               sync.Mutex
	connections      map[*pgx.Conn]bool
	closing, started bool
	active           sync.WaitGroup
	done, closed     chan struct{}
	base             context.Context
	cancel           context.CancelFunc
	server           *http.Server
}

// New takes ownership of distinct connections only on success. Configuration is
// validated by every kernel Store; the parser receives only a detached auth
// projection. There is no DSN, dial callback, SQL callback, retry or principal API.
func New(ctx context.Context, cfg protocol.Config, conns []*pgx.Conn) (*Service, error) {
	if len(conns) < 1 || len(conns) > 8 || len(cfg.Units) < 2 || len(cfg.Units) > 8 || len(cfg.Credentials) < 1 || len(cfg.Credentials) > 16 {
		return nil, closedError("SCHEMA")
	}
	// Preflight the WHOLE input before any Store can issue BEGIN/COMMIT. Caller
	// connections must remain exclusive and idle throughout this constructor.
	seen := map[*pgx.Conn]bool{}
	for _, conn := range conns {
		if conn == nil || seen[conn] {
			return nil, closedError("SCHEMA")
		}
		if conn.IsClosed() {
			return nil, closedError("DB_FAILURE")
		}
		seen[conn] = true
	}
	for _, conn := range conns {
		if conn.PgConn().IsBusy() || conn.PgConn().TxStatus() != 'I' {
			return nil, closedError("DB_BUSY")
		}
	}
	credentials := make([]admission.Credential, len(cfg.Credentials))
	for i, c := range cfg.Credentials {
		credentials[i] = admission.Credential{TokenSHA256: c.TokenSHA256, UnitID: c.UnitID}
	}
	parser, e := admission.NewParser(cfg.Units, credentials)
	if e != nil {
		return nil, closedError(e.Code())
	}
	slots := make([]slot, 0, len(conns))
	for _, conn := range conns {
		store, err := protocol.NewStore(ctx, conn, cfg)
		if err != nil {
			return nil, err
		}
		slots = append(slots, slot{conn, store})
	}
	base, cancel := context.WithCancel(context.Background())
	s := &Service{parser: parser, pool: make(chan slot, 8), connections: seen, done: make(chan struct{}), closed: make(chan struct{}), base: base, cancel: cancel}
	for _, entry := range slots {
		s.pool <- entry
	}
	s.server = &http.Server{Handler: http.HandlerFunc(s.serveHTTP), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 16384, ErrorLog: log.New(io.Discard, "", 0), BaseContext: func(net.Listener) context.Context { return base }}
	return s, nil
}

// Start owns the fixed-address listener; callers cannot request an external bind.
func (s *Service) Start() (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.started {
		return "", closedError("SCHEMA")
	}
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return "", closedError("DB_FAILURE")
	}
	s.started = true
	go func() { _ = s.server.Serve(l) }()
	return "http://" + l.Addr().String(), nil
}

// Close completion means every owned connection was closed. An expired caller
// context returns promptly while the same owned cleanup continues; another Close
// can await completion. Cancelled kernel work keeps its own bounded rollback.
func (s *Service) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.closing {
		s.closing = true
		close(s.done)
		s.cancel()
		go func() {
			_ = s.server.Close()
			s.active.Wait()
			s.mu.Lock()
			remaining := make([]*pgx.Conn, 0, len(s.connections))
			for conn := range s.connections {
				remaining = append(remaining, conn)
			}
			s.mu.Unlock()
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			for _, conn := range remaining {
				_ = conn.Close(cleanup)
			}
			close(s.closed)
		}()
	}
	s.mu.Unlock()
	select {
	case <-s.closed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) acquire(ctx context.Context) (slot, error) {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return slot{}, closedError("DB_BUSY")
	}
	s.active.Add(1)
	s.mu.Unlock()
	select {
	case entry := <-s.pool:
		if entry.conn.IsClosed() {
			s.discard(entry)
			s.active.Done()
			return slot{}, closedError("DB_FAILURE")
		}
		return entry, nil
	case <-ctx.Done():
		s.active.Done()
		return slot{}, closedError("DB_BUSY")
	case <-s.done:
		s.active.Done()
		return slot{}, closedError("DB_BUSY")
	}
}
func (s *Service) discard(entry slot) {
	cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = entry.conn.Close(cleanup)
	s.mu.Lock()
	delete(s.connections, entry.conn)
	s.mu.Unlock()
}
func (s *Service) release(entry slot) {
	defer s.active.Done()
	s.mu.Lock()
	closing := s.closing
	s.mu.Unlock()
	if closing || entry.conn.IsClosed() || entry.conn.PgConn().IsBusy() || entry.conn.PgConn().TxStatus() != 'I' {
		s.discard(entry)
		return
	}
	s.pool <- entry
}
func closedError(code string) error {
	status, _, ok := admission.ErrorFrame(code)
	if !ok {
		code = "DB_FAILURE"
		status = 503
	}
	return &protocol.LedgerError{Code: code, HTTPStatus: status}
}
func errorCode(err error) string {
	var le *protocol.LedgerError
	if errors.As(err, &le) && le != nil {
		if _, _, ok := admission.ErrorFrame(le.Code); ok {
			return le.Code
		}
	}
	return "DB_FAILURE"
}
func emit(w http.ResponseWriter, status int, ct string, body []byte) {
	w.Header().Set("Content-Type", ct)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
func emitError(w http.ResponseWriter, code string) {
	status, body, ok := admission.ErrorFrame(code)
	if !ok {
		status, body, _ = admission.ErrorFrame("DB_FAILURE")
	}
	emit(w, status, "application/json; charset=utf-8", body)
}

// An early refusal must not race a client's bounded upload with a TCP reset.
// Drain at most one binary-bound+1 to io.Discard (never business storage), under
// the server's existing read deadline. Larger/stalled transports still close.
// This is explicit transport cleanup, not a claim of zero raw body reads.
type transportBody struct{ io.ReadCloser }

func (b *transportBody) Close() error {
	_, _ = io.CopyN(io.Discard, b.ReadCloser, admission.BinaryLimit+1)
	return b.ReadCloser.Close()
}

func (s *Service) serveHTTP(w http.ResponseWriter, r *http.Request) {
	// Closing each loopback connection avoids promising reusable framing after
	// refused/oversized bodies. net/http owns transport drain/deadlines.
	r.Close = true
	w.Header().Set("Connection", "close")
	if r.Body != nil {
		r.Body = &transportBody{r.Body}
	}
	args, parseErr := s.parser.Parse(r)
	if parseErr != nil {
		emitError(w, parseErr.Code())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	entry, err := s.acquire(ctx)
	if err != nil {
		emitError(w, errorCode(err))
		return
	}
	defer s.release(entry)
	// Only the checked raw bearer is supplied, never an arbitrary principal.
	bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	body, ct, err := execute(ctx, entry.store, bearer, args)
	if err != nil {
		emitError(w, errorCode(err))
		return
	}
	emit(w, 200, ct, body)
}
func execute(ctx context.Context, store *protocol.Store, bearer string, a *admission.Request) ([]byte, string, error) {
	ct := "application/json; charset=utf-8"
	var cmd protocol.Command
	switch a.Operation {
	case "CREATE":
		cmd = protocol.CreateCommand{CaseID: a.CaseID, Key: a.Key, ExpectedRevision: a.ExpectedRevision, Title: a.Title, Participants: a.Participants}
	case "APPEND":
		cmd = protocol.AppendDocumentCommand{CaseID: a.CaseID, Key: a.Key, ExpectedRevision: a.ExpectedRevision, DocumentID: a.DocumentID, Content: a.Content}
	case "SEND":
		cmd = protocol.SendCommand{CaseID: a.CaseID, Key: a.Key, ExpectedRevision: a.ExpectedRevision, TransferID: a.TransferID, DestinationUnit: a.DestinationUnit, Kind: protocol.TransferKind(a.Kind), ReturnOf: a.ReturnOf, Reason: a.Reason}
	case "ACCEPT":
		cmd = protocol.AcceptCommand{CaseID: a.CaseID, Key: a.Key, ExpectedRevision: a.ExpectedRevision, TransferID: a.TransferID}
	case "CANCEL":
		cmd = protocol.CancelCommand{CaseID: a.CaseID, Key: a.Key, ExpectedRevision: a.ExpectedRevision, TransferID: a.TransferID}
	case "GET", "EXPORT":
		var data any
		var err error
		if a.Operation == "GET" {
			data, err = store.GetCase(ctx, bearer, a.CaseID, a.MaxOutputBytes)
		} else {
			data, err = store.ExportCase(ctx, bearer, a.CaseID, a.MaxOutputBytes)
		}
		if err != nil {
			return nil, "", err
		}
		body, err := json.Marshal(data)
		if err != nil {
			return nil, "", closedError("DB_FAILURE")
		}
		body = append(body, '\n')
		if len(body) > a.MaxOutputBytes || len(body) > admission.OutputLimit {
			return nil, "", closedError("OUTPUT_BYTES")
		}
		return body, ct, nil
	case "READ_VERSION":
		data, err := store.ReadVersion(ctx, bearer, a.CaseID, a.DocumentID, a.Version)
		if err != nil {
			return nil, "", err
		}
		if len(data.Bytes) > admission.BinaryLimit || data.Metadata.Size != len(data.Bytes) {
			return nil, "", closedError("DB_FAILURE")
		}
		return data.Bytes, "application/octet-stream", nil
	default:
		return nil, "", closedError("SCHEMA")
	}
	result, err := store.Execute(ctx, bearer, cmd)
	if err != nil {
		return nil, "", err
	}
	if len(result.ReceiptJSON) == 0 || len(result.ReceiptJSON) > 16384 || result.ReceiptJSON[len(result.ReceiptJSON)-1] != '\n' {
		return nil, "", closedError("DB_FAILURE")
	}
	return result.ReceiptJSON, ct, nil
}
