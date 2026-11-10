// Package ownedpg is the fixed disposable lab launcher used only by the demo.
// It accepts no user path, SQL, DSN, executable, unit configuration or bearer.
package ownedpg

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"github.com/jackc/pgx/v5"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"
)

var ErrLab = errors.New("LAB_FAILURE")

const bin = "/usr/lib/postgresql/17/bin/"

var nativeEnv = []string{"PATH=/usr/lib/postgresql/17/bin:/usr/bin:/bin", "LANG=C", "LC_ALL=C", "TZ=UTC"}

type Lab struct {
	root     string
	process  *exec.Cmd
	stopped  chan struct{}
	log      *os.File
	cfg      p.Config
	tokens   map[string]string
	conns    []*pgx.Conn
	once     sync.Once
	closeErr error
}

// Config and token access remain inside the demo package tree; no serializer or
// command exposes them. Returning a detached Config avoids accidental mutation.
func (l *Lab) Config() p.Config {
	return p.Config{Units: slices.Clone(l.cfg.Units), Credentials: slices.Clone(l.cfg.Credentials), Caps: l.cfg.Caps}
}
func (l *Lab) Bearer(actor string) string { return l.tokens[actor] }
func (l *Lab) Connections() []*pgx.Conn   { return slices.Clone(l.conns) }
func connect(ctx context.Context, socket, role string) (*pgx.Conn, error) {
	// pgx reads a service file whenever a service key is PRESENT (even empty).
	// Bind both to our own empty section, never to a path/service from PG env.
	// Every network/runtime parameter is fixed again on the parsed config.
	cfg, err := pgx.ParseConfig("host=" + socket + " port=5432 user=" + role + " dbname=postgres sslmode=disable sslcertmode=disable channel_binding=disable require_auth=none connect_timeout=2 password='' service=owned servicefile=" + filepath.Join(filepath.Dir(socket), "private-service.conf") + " passfile=/dev/null target_session_attrs=any min_protocol_version=3.0 max_protocol_version=3.0 options='' application_name=protocolo-lab")
	if err != nil {
		return nil, ErrLab
	}
	cfg.Host = socket
	cfg.Port = 5432
	cfg.User = role
	cfg.Database = "postgres"
	cfg.Password = ""
	cfg.TLSConfig = nil
	cfg.Fallbacks = nil
	cfg.ConnectTimeout = 2 * time.Second
	cfg.RuntimeParams = map[string]string{"client_encoding": "UTF8", "application_name": "protocolo-lab"}
	cfg.DialFunc = (&net.Dialer{Timeout: 2 * time.Second}).DialContext
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, ErrLab
	}
	return conn, nil
}
func Start(ctx context.Context) (out *Lab, err error) {
	if os.Getuid() == 0 {
		return nil, ErrLab
	}
	root, e := os.MkdirTemp("/tmp", "protocolo-demo-")
	if e != nil {
		return nil, ErrLab
	}
	l := &Lab{root: root, tokens: map[string]string{}}
	defer func() {
		if err != nil {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = l.Close(cleanup)
		}
	}()
	socket := filepath.Join(root, "s")
	if os.Mkdir(socket, 0700) != nil {
		return nil, ErrLab
	}
	if os.WriteFile(filepath.Join(root, "private-service.conf"), []byte("[owned]\n"), 0600) != nil {
		return nil, ErrLab
	}
	l.log, e = os.OpenFile(filepath.Join(root, "private-postgres.log"), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if e != nil {
		return nil, ErrLab
	}
	init := exec.CommandContext(ctx, bin+"initdb", "-D", filepath.Join(root, "db"), "-U", "lab", "-A", "trust", "--no-locale", "--encoding=UTF8")
	init.Env = slices.Clone(nativeEnv)
	init.Stdout = l.log
	init.Stderr = l.log
	if init.Run() != nil {
		return nil, ErrLab
	}
	l.process = exec.Command(bin+"postgres", "-D", filepath.Join(root, "db"), "-k", socket, "-c", "listen_addresses=", "-c", "shared_buffers=16MB", "-c", "max_connections=16", "-c", "fsync=on", "-c", "synchronous_commit=on", "-c", "log_parameter_max_length_on_error=0")
	l.process.Env = slices.Clone(nativeEnv)
	l.process.Stdout = l.log
	l.process.Stderr = l.log
	if l.process.Start() != nil {
		l.process = nil
		return nil, ErrLab
	}
	l.stopped = make(chan struct{})
	go func() { _ = l.process.Wait(); close(l.stopped) }()
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	for {
		probe := exec.CommandContext(ctx, bin+"pg_isready", "-h", socket, "-p", "5432", "-U", "lab", "-d", "postgres")
		probe.Env = slices.Clone(nativeEnv)
		if probe.Run() == nil {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ErrLab
		case <-l.stopped:
			return nil, ErrLab
		case <-deadline.C:
			return nil, ErrLab
		case <-time.After(20 * time.Millisecond):
		}
	}
	l.cfg = p.Config{Units: []string{"A", "B", "C", "X"}, Caps: p.DefaultCaps()}
	l.cfg.Caps.MaxCases = 2
	for _, a := range []struct {
		id, unit string
		role     p.Role
	}{{"actor-a", "A", p.RoleOperator}, {"actor-b", "B", p.RoleOperator}, {"actor-c", "C", p.RoleOperator}, {"auditor-c", "C", p.RoleAuditor}, {"outsider-x", "X", p.RoleOperator}} {
		raw := make([]byte, 32)
		if _, e = rand.Read(raw); e != nil {
			return nil, ErrLab
		}
		token := hex.EncodeToString(raw)
		l.tokens[a.id] = token
		l.cfg.Credentials = append(l.cfg.Credentials, p.Credential{TokenSHA256: sha256.Sum256([]byte(token)), ActorID: a.id, UnitID: a.unit, Role: a.role})
	}
	admin, e := connect(ctx, socket, "lab")
	if e != nil {
		return nil, ErrLab
	}
	e = p.InitializeNew(ctx, admin, l.cfg)
	cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_ = admin.Close(cleanup)
	cancel()
	if e != nil {
		return nil, ErrLab
	}
	for range 8 {
		conn, e := connect(ctx, socket, "protocol_runtime")
		if e != nil {
			return nil, ErrLab
		}
		l.conns = append(l.conns, conn)
	}
	return l, nil
}

// Close owns only paths/processes created by Start. A stopped/failed lab cannot
// be reconfigured to remove a caller-supplied path. It is safe to call twice.
func (l *Lab) Close(ctx context.Context) error {
	if l == nil {
		return nil
	}
	l.once.Do(func() {
		for _, conn := range l.conns {
			if conn.Close(ctx) != nil {
				l.closeErr = ErrLab
			}
		}
		if l.process != nil && l.process.Process != nil {
			_ = l.process.Process.Signal(syscall.SIGTERM)
			select {
			case <-l.stopped:
			case <-ctx.Done():
				_ = l.process.Process.Kill()
				<-l.stopped
				l.closeErr = ErrLab
			}
		}
		if l.log != nil && l.log.Close() != nil {
			l.closeErr = ErrLab
		}
		if l.root != "" && os.RemoveAll(l.root) != nil {
			l.closeErr = ErrLab
		}
	})
	return l.closeErr
}
