// Original Codex qualification of the frozen CLI contract through subprocesses.
// Compile with go test -c; the checker runs without a Go compiler in runtime.
package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const fixedCLI = "/app/protocolo-tramitacao-ledger"
const frozenSuccess = "{\"complete\":true,\"schema\":\"protocolo-demo/1\"}\n"

var fixedEnv = []string{"PATH=/usr/lib/postgresql/17/bin:/usr/bin:/bin", "HOME=/tmp", "LANG=C", "LC_ALL=C", "TZ=UTC"}

// Only a fixed resource-failure fixture may exec the fixed CLI. No argument,
// executable, DSN or callback is taken from a user/environment value.
func TestCLIResourceFixtureHelper(t *testing.T) {
	if os.Getenv("PROTOCOLO_TEST_RESOURCE_FIXTURE") != "filesize-zero" {
		return
	}
	signal.Ignore(syscall.SIGXFSZ)
	if syscall.Setrlimit(syscall.RLIMIT_FSIZE, &syscall.Rlimit{Cur: 0, Max: 0}) != nil {
		os.Exit(125)
	}
	if syscall.Exec(fixedCLI, []string{fixedCLI, "demo", "--assert"}, fixedEnv) != nil {
		os.Exit(125)
	}
}

type ownershipWatch struct {
	mu           sync.Mutex
	roots        map[string]bool
	pids         map[int]bool
	stop         chan struct{}
	stopped      chan struct{}
	first        bool
	cleanAtFirst bool
}

func (w *ownershipWatch) sample() {
	roots, _ := filepath.Glob("/tmp/protocolo-demo-*")
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, root := range roots {
		w.roots[root] = true
		b, e := os.ReadFile(filepath.Join(root, "db", "postmaster.pid"))
		if e != nil {
			continue
		}
		line, _, _ := strings.Cut(string(b), "\n")
		pid, e := strconv.Atoi(line)
		if e == nil && pid > 0 {
			w.pids[pid] = true
		}
	}
}
func beginWatch() *ownershipWatch {
	w := &ownershipWatch{roots: map[string]bool{}, pids: map[int]bool{}, stop: make(chan struct{}), stopped: make(chan struct{})}
	go func() {
		defer close(w.stopped)
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				w.sample()
			case <-w.stop:
				return
			}
		}
	}()
	return w
}
func (w *ownershipWatch) firstOutput() {
	w.sample()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.first {
		return
	}
	w.first = true
	w.cleanAtFirst = len(w.roots) > 0 && len(w.pids) > 0
	for root := range w.roots {
		if _, e := os.Stat(root); !os.IsNotExist(e) {
			w.cleanAtFirst = false
		}
	}
	for pid := range w.pids {
		if _, e := os.Stat("/proc/" + strconv.Itoa(pid)); !os.IsNotExist(e) {
			w.cleanAtFirst = false
		}
	}
}
func (w *ownershipWatch) finish(t *testing.T, requireObserved bool) {
	t.Helper()
	close(w.stop)
	<-w.stopped
	w.sample()
	w.mu.Lock()
	defer w.mu.Unlock()
	roots, _ := filepath.Glob("/tmp/protocolo-demo-*")
	if len(roots) != 0 {
		t.Fatal("owned lab root left after CLI")
	}
	for pid := range w.pids {
		if _, e := os.Stat("/proc/" + strconv.Itoa(pid)); !os.IsNotExist(e) {
			t.Fatal("observed postmaster not reaped")
		}
	}
	if requireObserved && (!w.first || !w.cleanAtFirst) {
		t.Fatal("first stdout was not observed after owned root removal/postmaster reap")
	}
	t.Logf("owned root observations=%d postmaster observations=%d first_stdout_after_cleanup=%t", len(w.roots), len(w.pids), w.cleanAtFirst)
}

type observedOutput struct {
	b bytes.Buffer
	w *ownershipWatch
}

func (o *observedOutput) Write(p []byte) (int, error) { o.w.firstOutput(); return o.b.Write(p) }
func cliState(t *testing.T, err error, process *os.ProcessState, want int) {
	t.Helper()
	if process == nil {
		t.Fatal("CLI did not start")
	}
	status, ok := process.Sys().(syscall.WaitStatus)
	if !ok || status.Signaled() || status.ExitStatus() != want {
		t.Fatalf("wrong CLI wait status: signaled=%t exit=%d want=%d", ok && status.Signaled(), process.ExitCode(), want)
	}
	if want == 0 && err != nil {
		t.Fatal("unexpected subprocess failure")
	}
	if want != 0 {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			t.Fatal("expected explicit process exit")
		}
	}
}

func TestCLIFrozenStdioContract(t *testing.T) {
	for _, name := range []string{"closed-stdin-demo", "help", "usage", "non-eof-stdin", "closed-stdout-sigpipe", "stdout-dev-full", "both-streams-dev-full", "usage-stderr-dev-full", "demo-failure-exit4"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			args := []string{"demo", "--assert"}
			want := 0
			switch name {
			case "help":
				args = []string{"--help"}
			case "usage", "usage-stderr-dev-full":
				args = []string{"demo", "--assert", "extra"}
				want = 2
			case "closed-stdout-sigpipe", "stdout-dev-full", "both-streams-dev-full":
				want = 3
			case "demo-failure-exit4":
				want = 4
			}
			cmd := exec.CommandContext(ctx, fixedCLI, args...)
			cmd.Env = append([]string(nil), fixedEnv...)
			if name == "demo-failure-exit4" {
				cmd = exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCLIResourceFixtureHelper$")
				cmd.Env = append(append([]string(nil), fixedEnv...), "PROTOCOLO_TEST_RESOURCE_FIXTURE=filesize-zero")
			}
			watch := beginWatch()
			out := &observedOutput{w: watch}
			var stderr bytes.Buffer
			cmd.Stdout = out
			cmd.Stderr = &stderr
			var closeFiles []*os.File
			defer func() {
				for _, f := range closeFiles {
					_ = f.Close()
				}
			}()
			if name == "closed-stdin-demo" || name == "non-eof-stdin" {
				r, w, e := os.Pipe()
				if e != nil {
					t.Fatal("stdin fixture pipe")
				}
				cmd.Stdin = r
				closeFiles = append(closeFiles, r, w)
				if name == "closed-stdin-demo" {
					_ = w.Close()
				}
			}
			if name == "closed-stdout-sigpipe" {
				r, w, e := os.Pipe()
				if e != nil {
					t.Fatal("stdout fixture pipe")
				}
				_ = r.Close()
				cmd.Stdout = w
				closeFiles = append(closeFiles, w)
			}
			if name == "stdout-dev-full" || name == "both-streams-dev-full" || name == "usage-stderr-dev-full" {
				f, e := os.OpenFile("/dev/full", os.O_WRONLY, 0)
				if e != nil {
					t.Fatal("devfull fixture unavailable")
				}
				closeFiles = append(closeFiles, f)
				if name != "usage-stderr-dev-full" {
					cmd.Stdout = f
				}
				if name != "stdout-dev-full" {
					cmd.Stderr = f
				}
				if name == "usage-stderr-dev-full" {
					want = 3
				}
			}
			err := cmd.Run()
			cliState(t, err, cmd.ProcessState, want)
			watch.finish(t, name == "closed-stdin-demo" || name == "non-eof-stdin")
			switch name {
			case "closed-stdin-demo", "non-eof-stdin":
				if out.b.String() != frozenSuccess || stderr.Len() != 0 {
					t.Fatal("demo stdout/stderr differs from frozen contract")
				}
			case "help":
				if out.b.Len() == 0 || out.b.Len() > 4096 || !strings.Contains(out.b.String(), "protocolo-tramitacao-ledger demo --assert") || stderr.Len() != 0 {
					t.Fatal("help contract")
				}
			case "usage":
				if out.b.Len() != 0 || stderr.String() != "protocolo-tramitacao-ledger: invalid usage; see --help\n" {
					t.Fatal("usage contract")
				}
			case "demo-failure-exit4":
				if out.b.Len() != 0 || stderr.String() != "protocolo-tramitacao-ledger: demo failed\n" {
					t.Fatal("resource failure leaked or fabricated output")
				}
			default:
				if out.b.Len() != 0 || stderr.Len() > 16384 {
					t.Fatal("I/O failure emitted unexpected stdout/diagnostic")
				}
			}
		})
	}
}

// The parent-side observer is only a test writer, not a product callback.
var _ io.Writer = (*observedOutput)(nil)
