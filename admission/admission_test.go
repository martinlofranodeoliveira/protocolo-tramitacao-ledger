package admission_test

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/admission"
)

// Frozen BEFORE these helpers; valid cases mean admission, not mutation success.
//
//go:embed testdata/parser-goldens.v2.json
var literalGoldens []byte

type goldenCase struct {
	ID              string `json:"id"`
	Route, Expected string
	Auth            string         `json:"auth_case"`
	BodyUTF8        *string        `json:"body_utf8"`
	BodyHex         *string        `json:"body_hex"`
	BodyRecipe      map[string]any `json:"body_recipe"`
	Path            string
	Headers         map[string]string
	Multi           map[string][]string `json:"headers_multi"`
	Dispatch        bool                `json:"kernel_dispatch"`
}
type literalFrame struct {
	Code   string
	Status int `json:"http_status"`
	UTF8   string
	Bytes  int
	SHA    string `json:"sha256"`
}
type corpus struct {
	Cases  []goldenCase   `json:"parser_cases"`
	Added  []goldenCase   `json:"additional_parser_cases"`
	Frames []literalFrame `json:"error_frames"`
}

func load(t *testing.T) corpus {
	t.Helper()
	var c corpus
	if e := json.Unmarshal(literalGoldens, &c); e != nil {
		t.Fatal("fixture decode")
	}
	return c
}
func token(t *testing.T) string {
	t.Helper()
	var b [32]byte
	if _, e := rand.Read(b[:]); e != nil {
		t.Fatal("random fixture unavailable")
	}
	return hex.EncodeToString(b[:])
}
func parser(t *testing.T) (*admission.Parser, string) {
	t.Helper()
	bearer := token(t)
	p, e := admission.NewParser([]string{"A", "B", "C"}, []admission.Credential{{TokenSHA256: sha256.Sum256([]byte(bearer)), UnitID: "A"}})
	if e != nil {
		t.Fatal("fixture configuration")
	}
	return p, bearer
}
func materialize(t *testing.T, c goldenCase, byID map[string]goldenCase) []byte {
	t.Helper()
	if c.BodyUTF8 != nil {
		return []byte(*c.BodyUTF8)
	}
	if c.BodyHex != nil {
		b, e := hex.DecodeString(*c.BodyHex)
		if e != nil {
			t.Fatal("fixture hex")
		}
		return b
	}
	if base, ok := c.BodyRecipe["base_case"].(string); ok {
		b := materialize(t, byID[base], byID)
		n := int(c.BodyRecipe["append_ascii_space_until_total_bytes"].(float64))
		if n < len(b) {
			t.Fatal("fixture bound")
		}
		return append(b, bytes.Repeat([]byte{' '}, n-len(b))...)
	}
	if encoded, ok := c.BodyRecipe["repeat_hex"].(string); ok {
		b, e := hex.DecodeString(encoded)
		if e != nil {
			t.Fatal("fixture repeat")
		}
		return bytes.Repeat(b, int(c.BodyRecipe["count"].(float64)))
	}
	return nil
}
func fixtureRequest(t *testing.T, c goldenCase, body []byte, bearer string) *http.Request {
	t.Helper()
	path := "/v1/cases"
	method := "POST"
	switch c.Route {
	case "send":
		path = "/v1/cases/C1/transfers"
	case "append":
		path = "/v1/cases/C1/documents/D1/versions"
	case "get":
		method = "GET"
		path = "/v1/cases/C1"
	}
	if c.Path != "" {
		path = c.Path
	}
	r, e := http.NewRequest(method, path, bytes.NewReader(body))
	if e != nil {
		t.Fatal("fixture request")
	}
	if method == "POST" {
		r.Header.Set("Content-Type", "application/json")
	}
	if c.Route == "append" {
		r.Header.Set("Content-Type", "application/octet-stream")
		r.Header.Set("X-Protocolo-Expected-Revision", "1")
		r.Header.Set("X-Protocolo-Key", "append-1")
	}
	r.Header.Set("Authorization", "Bearer "+bearer)
	for k, v := range c.Headers {
		r.Header.Set(k, v)
	}
	for k, vs := range c.Multi {
		r.Header.Del(k)
		for _, v := range vs {
			r.Header.Add(k, v)
		}
	}
	switch c.Auth {
	case "MISSING":
		r.Header.Del("Authorization")
	case "WELL_FORMED_UNKNOWN":
		r.Header.Set("Authorization", "Bearer "+token(t))
	case "DUPLICATE_HEADER":
		r.Header.Add("Authorization", "Bearer "+bearer)
	case "LOWERCASE_BEARER_SCHEME":
		r.Header.Set("Authorization", "bearer "+bearer)
	}
	return r
}

func TestFrozen41ParserGoldens(t *testing.T) {
	c := load(t)
	all := append(c.Cases, c.Added...)
	if len(all) != 41 {
		t.Fatal("frozen case count changed")
	}
	byID := map[string]goldenCase{}
	for _, x := range all {
		if _, ok := byID[x.ID]; ok {
			t.Fatal("duplicate fixture ID")
		}
		byID[x.ID] = x
	}
	p, bearer := parser(t)
	for _, x := range all {
		t.Run(x.ID, func(t *testing.T) {
			body := materialize(t, x, byID)
			r := fixtureRequest(t, x, body, bearer)
			got, e := p.Parse(r)
			label := "ADMIT_TO_KERNEL"
			if e != nil {
				label = e.Code() + strconv.Itoa(e.HTTPStatus())
			}
			if label != x.Expected {
				t.Fatalf("got %s; want %s", label, x.Expected)
			}
			if (e == nil) != x.Dispatch {
				t.Fatal("admission flag mismatch")
			}
			if e != nil && got != nil {
				t.Fatal("partial arguments on refusal")
			}
			if e == nil && got == nil {
				t.Fatal("missing admitted arguments")
			}
			if x.ID == "get-output-zero-to-kernel" && got.MaxOutputBytes != 0 {
				t.Fatal("zero cap changed")
			}
			if x.ID == "binary-empty" && (got.Content == nil || len(got.Content) != 0) {
				t.Fatal("empty binary must be nonnil zero bytes")
			}
		})
	}
}
func TestFrozen23ErrorFrames(t *testing.T) {
	c := load(t)
	if len(c.Frames) != 23 {
		t.Fatal("frozen frame count changed")
	}
	for _, f := range c.Frames {
		t.Run(f.Code, func(t *testing.T) {
			status, b, ok := admission.ErrorFrame(f.Code)
			h := sha256.Sum256(b)
			if !ok || status != f.Status || string(b) != f.UTF8 || len(b) != f.Bytes || hex.EncodeToString(h[:]) != f.SHA {
				t.Fatal("closed literal frame mismatch")
			}
		})
	}
	if status, b, ok := admission.ErrorFrame("SQL or arbitrary diagnostic"); ok || status != 0 || b != nil {
		t.Fatal("unknown frame accepted")
	}
}

type observedBody struct {
	r             io.Reader
	reads, closed int
}

func (b *observedBody) Read(p []byte) (int, error) { b.reads++; return b.r.Read(p) }
func (b *observedBody) Close() error               { b.closed++; return nil }
func TestRefusalReadsAndClosing(t *testing.T) {
	p, bearer := parser(t)
	for _, which := range []string{"unauthenticated", "declared-oversize"} {
		t.Run(which, func(t *testing.T) {
			b := &observedBody{r: strings.NewReader("must not be read")}
			r, _ := http.NewRequest("POST", "/v1/cases", nil)
			r.Body = b
			r.Header.Set("Content-Type", "application/json")
			r.Header.Set("Authorization", "Bearer "+bearer)
			want := "INPUT_BYTES"
			r.ContentLength = 16385
			if which == "unauthenticated" {
				r.Header.Del("Authorization")
				want = "UNAUTHENTICATED"
			}
			got, e := p.Parse(r)
			if got != nil || e == nil || e.Code() != want || b.reads != 0 || b.closed != 1 {
				t.Fatal("early refusal must close without body read")
			}
		})
	}
	b := &observedBody{r: strings.NewReader(strings.Repeat(" ", 16385))}
	r, _ := http.NewRequest("POST", "/v1/cases", nil)
	r.Body = b
	r.ContentLength = -1
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer "+bearer)
	got, e := p.Parse(r)
	if got != nil || e == nil || e.Code() != "INPUT_BYTES" || b.closed != 1 {
		t.Fatal("unknown-length limit/close")
	}
}
func TestOwnedBinaryAndConfig(t *testing.T) {
	bearer := token(t)
	units := []string{"A", "B"}
	creds := []admission.Credential{{TokenSHA256: sha256.Sum256([]byte(bearer)), UnitID: "A"}}
	p, e := admission.NewParser(units, creds)
	if e != nil {
		t.Fatal("fixture")
	}
	units[0] = "X"
	creds[0].UnitID = "X"
	creds[0].TokenSHA256 = [32]byte{}
	input := []byte{65, 0, 10}
	r := fixtureRequest(t, goldenCase{Route: "append"}, input, bearer)
	got, e := p.Parse(r)
	if e != nil {
		t.Fatal("detached configuration changed")
	}
	input[0] = 66
	if !bytes.Equal(got.Content, []byte{65, 0, 10}) {
		t.Fatal("content aliases caller buffer")
	}
	_, e = admission.NewParser([]string{"A", "A"}, nil)
	if e == nil || e.Code() != "SCHEMA" {
		t.Fatal("duplicate units configuration")
	}
}
func TestAllFrozenRoutesAndClosedPaths(t *testing.T) {
	p, bearer := parser(t)
	cases := []struct{ method, path, body, op string }{
		{"GET", "/v1/cases/C1", "", "GET"}, {"GET", "/v1/cases/C1/export", "", "EXPORT"}, {"GET", "/v1/cases/C1/documents/D1/versions/1/content", "", "READ_VERSION"},
		{"POST", "/v1/cases/C1/transfers/T1/accept", `{"expected_revision":3,"key":"accept-1"}`, "ACCEPT"}, {"POST", "/v1/cases/C1/transfers/T1/cancel", `{"expected_revision":3,"key":"cancel-1"}`, "CANCEL"},
	}
	for _, x := range cases {
		t.Run(x.op, func(t *testing.T) {
			r, _ := http.NewRequest(x.method, x.path, strings.NewReader(x.body))
			r.Header.Set("Authorization", "Bearer "+bearer)
			if x.method == "POST" {
				r.Header.Set("Content-Type", "application/json")
			}
			got, e := p.Parse(r)
			if e != nil || got.Operation != x.op {
				t.Fatal("frozen route failed admission")
			}
		})
	}
	for _, path := range []string{"/v1/cases/C1/", "/v1//cases/C1", "/v1/cases/../C1", "/v1/cases/C1?x=1", "/v1/cases/C1?", "/v1/cases/C1/documents/D1/versions/01/content", "/v1/cases/C1/documents/D1/versions/9/content"} {
		t.Run(path, func(t *testing.T) {
			r, _ := http.NewRequest("GET", path, nil)
			r.Header.Set("Authorization", "Bearer "+bearer)
			got, e := p.Parse(r)
			if got != nil || e == nil || e.Code() != "NOT_FOUND" {
				t.Fatal("noncanonical route admitted")
			}
		})
	}
}
func TestAdditionalLiteralJSONAndHeaderBoundaries(t *testing.T) {
	p, bearer := parser(t)
	base := `{"case_id":"C1","title":"x","participants":["A","B"],"expected_revision":0,"key":"k"}`
	cases := []struct{ name, body, code string }{
		{"escaped-backslash-is-not-surrogate", strings.Replace(base, `"x"`, `"\\ud800"`, 1), ""},
		{"invalid-pair", strings.Replace(base, `"x"`, `"\ud800\u0041"`, 1), "SCHEMA"},
		{"reversed-pair", strings.Replace(base, `"x"`, `"\udc00\ud800"`, 1), "SCHEMA"},
		{"negative-domain-revision", strings.Replace(base, `"expected_revision":0`, `"expected_revision":-1`, 1), "INVALID_INPUT"},
		{"huge-domain-revision", strings.Replace(base, `"expected_revision":0`, `"expected_revision":999999999999999999999999999999`, 1), "INVALID_INPUT"},
		{"null-title", strings.Replace(base, `"title":"x"`, `"title":null`, 1), "SCHEMA"},
		{"blank-title", strings.Replace(base, `"title":"x"`, `"title":" "`, 1), "INVALID_INPUT"},
		{"control-title", strings.Replace(base, `"title":"x"`, `"title":"\u0000"`, 1), "INVALID_INPUT"},
		{"participant-number", strings.Replace(base, `["A","B"]`, `["A",1]`, 1), "SCHEMA"},
		{"participant-duplicate", strings.Replace(base, `["A","B"]`, `["A","A"]`, 1), "INVALID_INPUT"},
		{"participant-unknown", strings.Replace(base, `["A","B"]`, `["A","Z"]`, 1), "INVALID_INPUT"},
		{"nan", strings.Replace(base, `"expected_revision":0`, `"expected_revision":NaN`, 1), "SCHEMA"},
	}
	for _, x := range cases {
		t.Run(x.name, func(t *testing.T) {
			r := fixtureRequest(t, goldenCase{Route: "create"}, []byte(x.body), bearer)
			got, e := p.Parse(r)
			if x.code == "" {
				if e != nil || got == nil {
					t.Fatal("valid literal rejected")
				}
			} else if got != nil || e == nil || e.Code() != x.code {
				t.Fatal("typed/domain rejection mismatch")
			}
		})
	}
	for _, x := range []struct{ name, value, code string }{{"comma", "0,1", "SCHEMA"}, {"visible-ows", " 0 ", "SCHEMA"}, {"over-hard", "2097153", "INVALID_INPUT"}} {
		t.Run(x.name, func(t *testing.T) {
			r := fixtureRequest(t, goldenCase{Route: "get"}, nil, bearer)
			r.Header.Set("X-Protocolo-Max-Output-Bytes", x.value)
			got, e := p.Parse(r)
			if got != nil || e == nil || e.Code() != x.code {
				t.Fatal("output header rejection")
			}
		})
	}
}
func TestStdlibHeaderObservabilityNoTCP(t *testing.T) {
	p, bearer := parser(t)
	for _, x := range []struct{ name, auth, extra, want string }{
		{"trimmed-ows", " \tBearer " + bearer + " \t", "", ""},
		{"identical-content-length", "Bearer " + bearer, "Content-Length: 0\r\n", ""},
		{"exposed-duplicate-auth", "Bearer " + bearer, "Authorization: Bearer " + bearer + "\r\n", "UNAUTHENTICATED"},
	} {
		t.Run(x.name, func(t *testing.T) {
			raw := "POST /v1/cases/C1/documents/D1/versions HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization:" + x.auth + "\r\nContent-Type: application/octet-stream\r\nX-Protocolo-Expected-Revision: \t1 \t\r\nX-Protocolo-Key: k\r\nContent-Length: 0\r\n" + x.extra + "\r\n"
			r, e := http.ReadRequest(bufio.NewReader(strings.NewReader(raw)))
			if e != nil {
				t.Fatal("stdlib transport rejected observation fixture")
			}
			t.Logf("observed authorization_values=%d content_length=%d revision=%q", len(r.Header.Values("Authorization")), r.ContentLength, r.Header.Values("X-Protocolo-Expected-Revision"))
			got, parseErr := p.Parse(r)
			if x.want == "" {
				if parseErr != nil || got == nil {
					t.Fatal("normalized semantic value rejected")
				}
			} else if got != nil || parseErr == nil || parseErr.Code() != x.want {
				t.Fatal("visible duplicate not rejected")
			}
		})
	}
}

func TestClosedHeaderGrammarRegressions(t *testing.T) {
	p, bearer := parser(t)
	for _, x := range []struct{ name, route, key, value string }{
		{"media-type-is-exact", "create", "Content-Type", "APPLICATION/JSON; charset=utf-8"},
		{"combined-binary-key", "append", "X-Protocolo-Key", "one,two"},
	} {
		t.Run(x.name, func(t *testing.T) {
			body := []byte(`{"case_id":"C1","title":"x","participants":["A","B"],"expected_revision":0,"key":"k"}`)
			if x.route == "append" {
				body = nil
			}
			r := fixtureRequest(t, goldenCase{Route: x.route}, body, bearer)
			r.Header.Set(x.key, x.value)
			got, e := p.Parse(r)
			if got != nil || e == nil || e.Code() != "SCHEMA" {
				t.Fatal("closed header grammar must return SCHEMA without partial arguments")
			}
		})
	}
}
