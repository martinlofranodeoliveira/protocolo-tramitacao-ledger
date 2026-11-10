// Codex support CLI integration, separate from the incomplete primary output.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/httpservice"
	"github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/internal/ownedpg"
	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const help = "Protocolo Tramitação Ledger\n\nUsage:\n  protocolo-tramitacao-ledger demo --assert\n  protocolo-tramitacao-ledger --help\n\nSynthetic custody and retained binary documents in a fresh owned PostgreSQL17\ncluster. No DSN, public listener, tokens, SQL, paths or stdin are accepted.\nBootstrap is only for the new isolated cluster; never a shared database.\n"

var errDemo = errors.New("DEMO_FAILED")

func writeFull(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if n > 0 {
			b = b[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
func run(args []string) int {
	if len(args) == 1 && args[0] == "--help" {
		if writeFull(os.Stdout, []byte(help)) != nil {
			return 3
		}
		return 0
	}
	if len(args) != 2 || args[0] != "demo" || args[1] != "--assert" {
		if writeFull(os.Stderr, []byte("protocolo-tramitacao-ledger: invalid usage; see --help\n")) != nil {
			return 3
		}
		return 2
	}
	if demo() != nil {
		if writeFull(os.Stderr, []byte("protocolo-tramitacao-ledger: demo failed\n")) != nil {
			return 3
		}
		return 4
	}
	if writeFull(os.Stdout, []byte("{\"complete\":true,\"schema\":\"protocolo-demo/1\"}\n")) != nil {
		return 3
	}
	return 0
}
func main() { signal.Ignore(syscall.SIGPIPE); os.Exit(run(os.Args[1:])) }

type response struct {
	status int
	body   []byte
	ctype  string
}
type client struct {
	url  string
	http *http.Client
	lab  *ownedpg.Lab
	ctx  context.Context
}

func (c *client) request(actor, method, path, ctype string, body []byte, headers map[string]string) (response, error) {
	req, err := http.NewRequestWithContext(c.ctx, method, c.url+path, bytes.NewReader(body))
	if err != nil {
		return response{}, errDemo
	}
	if actor != "" {
		req.Header.Set("Authorization", "Bearer "+c.lab.Bearer(actor))
	}
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	r, err := c.http.Do(req)
	if err != nil {
		return response{}, errDemo
	}
	defer r.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(r.Body, (2<<20)+1))
	if err != nil || len(raw) > 2<<20 {
		return response{}, errDemo
	}
	return response{r.StatusCode, raw, r.Header.Get("Content-Type")}, nil
}
func (c *client) json(actor, method, path string, value any) (response, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return response{}, errDemo
	}
	return c.request(actor, method, path, "application/json", raw, nil)
}
func good(r response, err error) error {
	if err != nil || r.status != 200 || r.ctype != "application/json; charset=utf-8" || len(r.body) == 0 || r.body[len(r.body)-1] != '\n' {
		return errDemo
	}
	return nil
}
func errorFrame(r response, err error, status int, reason string) error {
	want := []byte("{\"complete\":false,\"reason\":\"" + reason + "\",\"schema\":\"protocolo-error/1\"}\n")
	if err != nil || r.status != status || r.ctype != "application/json; charset=utf-8" || !bytes.Equal(r.body, want) {
		return errDemo
	}
	return nil
}
func (c *client) view(actor string, revision int, custodian string, pending bool) error {
	r, err := c.request(actor, "GET", "/v1/cases/C1", "", nil, nil)
	if good(r, err) != nil {
		return errDemo
	}
	var v p.CaseView
	if json.Unmarshal(r.body, &v) != nil || v.Schema != "protocolo-case/1" || v.Revision != revision || v.CustodianUnit != custodian || (v.PendingTransfer != nil) != pending {
		return errDemo
	}
	return nil
}
func demo() (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	lab, err := ownedpg.Start(ctx)
	if err != nil {
		return errDemo
	}
	var service *httpservice.Service
	defer func() {
		if service != nil {
			cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
			closeErr := service.Close(cleanup)
			stop()
			if closeErr != nil {
				// A caller timeout is not completion: Service still owns these Conns.
				// Preserve failure, then await the SAME cleanup before Lab can close them.
				// No universal wall-clock bound is claimed for OS/driver teardown.
				err = errDemo
				if service.Close(context.Background()) != nil {
					err = errDemo
				}
			}
		}
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
		if lab.Close(cleanup) != nil {
			err = errDemo
		}
		stop()
	}()
	service, err = httpservice.New(ctx, lab.Config(), lab.Connections())
	if err != nil {
		return errDemo
	}
	url, err := service.Start()
	if err != nil {
		return errDemo
	}
	transport := &http.Transport{Proxy: nil, DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, MaxConnsPerHost: 2, ResponseHeaderTimeout: 4 * time.Second}
	defer transport.CloseIdleConnections()
	cli := &client{url: url, http: &http.Client{Transport: transport, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, lab: lab, ctx: ctx}
	create := func(id, key string) map[string]any {
		return map[string]any{"case_id": id, "expected_revision": 0, "key": key, "participants": []string{"A", "B", "C"}, "title": "Demo sintetico"}
	}
	r, e := cli.json("actor-a", "POST", "/v1/cases", create("C1", "create"))
	if good(r, e) != nil {
		return errDemo
	}
	headers := map[string]string{"X-Protocolo-Expected-Revision": "1", "X-Protocolo-Key": "doc-v1"}
	binary := []byte{'A', 0, '\n'}
	r, e = cli.request("actor-a", "POST", "/v1/cases/C1/documents/D1/versions", "application/octet-stream", binary, headers)
	if good(r, e) != nil {
		return errDemo
	}
	oldDocument := bytes.Clone(r.body)
	r, e = cli.request("actor-a", "POST", "/v1/cases/C1/documents/D1/versions", "application/octet-stream", []byte{}, map[string]string{"X-Protocolo-Expected-Revision": "2", "X-Protocolo-Key": "doc-v2"})
	if good(r, e) != nil {
		return errDemo
	}
	send := map[string]any{"transfer_id": "T1", "destination_unit": "B", "kind": "FORWARD", "return_of": nil, "reason": nil, "expected_revision": 3, "key": "send"}
	r, e = cli.json("actor-a", "POST", "/v1/cases/C1/transfers", send)
	if good(r, e) != nil {
		return errDemo
	}
	oldSend := bytes.Clone(r.body)
	if cli.view("actor-c", 4, "A", true) != nil {
		return errDemo
	}
	r, e = cli.json("actor-b", "POST", "/v1/cases/C1/transfers/T1/accept", map[string]any{"expected_revision": 4, "key": "accept"})
	if good(r, e) != nil || cli.view("actor-c", 5, "B", false) != nil {
		return errDemo
	}
	r, e = cli.request("actor-a", "POST", "/v1/cases/C1/documents/D1/versions", "application/octet-stream", binary, headers)
	if good(r, e) != nil || !bytes.Equal(r.body, oldDocument) {
		return errDemo
	}
	r, e = cli.json("actor-b", "POST", "/v1/cases/C1/transfers", map[string]any{"transfer_id": "T2", "destination_unit": "A", "kind": "RETURN", "return_of": "T1", "reason": "devolucao sintetica", "expected_revision": 5, "key": "return"})
	if good(r, e) != nil || cli.view("actor-c", 6, "B", true) != nil {
		return errDemo
	}
	r, e = cli.json("actor-a", "POST", "/v1/cases/C1/transfers/T2/accept", map[string]any{"expected_revision": 6, "key": "accept-return"})
	if good(r, e) != nil || cli.view("actor-c", 7, "A", false) != nil {
		return errDemo
	}
	r, e = cli.json("actor-a", "POST", "/v1/cases/C1/transfers", send)
	if good(r, e) != nil || !bytes.Equal(r.body, oldSend) {
		return errDemo
	}
	for _, v := range []struct {
		path string
		want []byte
	}{{"1", binary}, {"2", []byte{}}} {
		r, e = cli.request("auditor-c", "GET", "/v1/cases/C1/documents/D1/versions/"+v.path+"/content", "", nil, nil)
		if e != nil || r.status != 200 || r.ctype != "application/octet-stream" || !bytes.Equal(r.body, v.want) {
			return errDemo
		}
	}
	r, e = cli.request("auditor-c", "GET", "/v1/cases/C1/export", "", nil, nil)
	if good(r, e) != nil {
		return errDemo
	}
	var exported p.ExportView
	if json.Unmarshal(r.body, &exported) != nil || exported.Schema != "protocolo-export/1" || len(exported.Events) != 7 || len(exported.Transfers) != 2 || len(exported.DocumentVersions) != 2 || exported.DocumentVersions[0].SHA256 != "c0952f6a0dee8b4de59f19b330e8073ed0f41aed135f4f18fb746278c7373f94" || exported.DocumentVersions[1].SHA256 != "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		return errDemo
	}
	r, e = cli.request("", "GET", "/v1/cases/C1", "", nil, nil)
	if errorFrame(r, e, 401, "UNAUTHENTICATED") != nil {
		return errDemo
	}
	r, e = cli.json("auditor-c", "POST", "/v1/cases", create("C2", "auditor"))
	if errorFrame(r, e, 403, "READ_ONLY") != nil {
		return errDemo
	}
	for _, id := range []string{"C1", "missing"} {
		r, e = cli.request("outsider-x", "GET", "/v1/cases/"+id, "", nil, map[string]string{"X-Protocolo-Max-Output-Bytes": "0"})
		if errorFrame(r, e, 404, "NOT_FOUND") != nil {
			return errDemo
		}
	}
	r, e = cli.request("actor-b", "GET", "/v1/cases/C1", "", nil, map[string]string{"X-Protocolo-Max-Output-Bytes": "0"})
	if errorFrame(r, e, 422, "OUTPUT_BYTES") != nil {
		return errDemo
	}
	r, e = cli.json("actor-a", "POST", "/v1/cases", create("C2", "create2"))
	if good(r, e) != nil {
		return errDemo
	}
	r, e = cli.json("actor-a", "POST", "/v1/cases", create("C3", "over-cap"))
	if errorFrame(r, e, 422, "CASE_BUDGET") != nil {
		return errDemo
	}
	return nil
}
