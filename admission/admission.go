// Package admission implements only pre-kernel HTTP admission. It does not
// execute commands, authorize custody, open a database, or claim application.
package admission

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
)

const JSONLimit = 16384
const BinaryLimit = 262144
const OutputLimit = 2097152

// Credential is only the detached authentication projection needed at this
// boundary. The future kernel still authenticates using its own full Config.
type Credential struct {
	TokenSHA256 [32]byte
	UnitID      string
}
type Parser struct {
	units       map[string]bool
	credentials map[[32]byte]string
}

// Request contains admitted arguments, never a principal, token, credential
// digest, APPLIED status, receipt, or result from the unknown kernel.
type Request struct {
	Operation, CaseID, DocumentID, TransferID, DestinationUnit string
	Title, Key, Kind                                           string
	ExpectedRevision, Version, MaxOutputBytes                  int
	Participants                                               []string
	ReturnOf, Reason                                           *string
	Content                                                    []byte
}

type Error struct {
	code   string
	status int
}

func (e *Error) Error() string   { return e.code }
func (e *Error) Code() string    { return e.code }
func (e *Error) HTTPStatus() int { return e.status }
func failure(code string) *Error { status, _, _ := ErrorFrame(code); return &Error{code, status} }

// ErrorFrame renders only known codes, with exactly the closed ASCII key order.
// A caller cannot inject a status or arbitrary diagnostic through this function.
func ErrorFrame(code string) (int, []byte, bool) {
	status := 0
	switch code {
	case "INVALID_INPUT", "SCHEMA":
		status = 400
	case "UNAUTHENTICATED":
		status = 401
	case "NOT_FOUND":
		status = 404
	case "READ_ONLY", "CUSTODY_AUTHORITY", "DESTINATION_AUTHORITY":
		status = 403
	case "STALE_REVISION", "KEY_CONFLICT", "PENDING_EXISTS", "TRANSFER_TERMINAL", "DOCUMENT_PENDING", "RETURN_LINEAGE":
		status = 409
	case "CASE_BUDGET", "EVENT_BUDGET", "DOCUMENT_BUDGET", "VERSION_BUDGET", "BYTE_BUDGET", "OUTPUT_BYTES":
		status = 422
	case "INPUT_BYTES":
		status = 413
	case "DB_BUSY", "DB_FAILURE", "COMMIT_UNKNOWN":
		status = 503
	default:
		return 0, nil, false
	}
	frame := struct {
		Complete bool   `json:"complete"`
		Reason   string `json:"reason"`
		Schema   string `json:"schema"`
	}{false, code, "protocolo-error/1"}
	b, _ := json.Marshal(frame)
	return status, append(b, '\n'), true
}

func NewParser(units []string, credentials []Credential) (*Parser, *Error) {
	if len(units) > 8 || len(credentials) > 16 {
		return nil, failure("SCHEMA")
	}
	p := &Parser{make(map[string]bool), make(map[[32]byte]string)}
	for _, unit := range units {
		if !identifier(unit) || p.units[unit] {
			return nil, failure("SCHEMA")
		}
		p.units[unit] = true
	}
	for _, c := range credentials {
		if !p.units[c.UnitID] {
			return nil, failure("SCHEMA")
		}
		if _, found := p.credentials[c.TokenSHA256]; found {
			return nil, failure("SCHEMA")
		}
		p.credentials[c.TokenSHA256] = c.UnitID
	}
	return p, nil
}

func (p *Parser) authenticate(h http.Header) (string, *Error) {
	values := h.Values("Authorization")
	if len(values) != 1 || !strings.HasPrefix(values[0], "Bearer ") {
		return "", failure("UNAUTHENTICATED")
	}
	token := values[0][7:]
	if len(token) != 64 {
		return "", failure("UNAUTHENTICATED")
	}
	for i := range token {
		c := token[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return "", failure("UNAUTHENTICATED")
		}
	}
	unit, ok := p.credentials[sha256.Sum256([]byte(token))]
	if !ok {
		return "", failure("UNAUTHENTICATED")
	}
	return unit, nil
}

// Parse owns/closes the request body on every path. All header checks concern
// values exposed by net/http; removed raw OWS/normalized raw CL are not claimed.
func (p *Parser) Parse(r *http.Request) (*Request, *Error) {
	if r == nil {
		return nil, failure("SCHEMA")
	}
	if r.Body != nil {
		defer r.Body.Close()
	}
	unit, err := p.authenticate(r.Header)
	if err != nil {
		return nil, err
	}
	a, err := route(r)
	if err != nil {
		return nil, err
	}
	if len(r.Header.Values("Content-Encoding")) != 0 {
		return nil, failure("SCHEMA")
	}
	appendRoute := a.Operation == "APPEND"
	readRoute := a.Operation == "GET" || a.Operation == "EXPORT" || a.Operation == "READ_VERSION"
	for _, h := range []string{"X-Protocolo-Expected-Revision", "X-Protocolo-Key"} {
		if !appendRoute && len(r.Header.Values(h)) != 0 {
			return nil, failure("SCHEMA")
		}
	}
	if a.Operation != "GET" && a.Operation != "EXPORT" && len(r.Header.Values("X-Protocolo-Max-Output-Bytes")) != 0 {
		return nil, failure("SCHEMA")
	}
	if a.Operation == "GET" || a.Operation == "EXPORT" {
		a.MaxOutputBytes = OutputLimit
		if values := r.Header.Values("X-Protocolo-Max-Output-Bytes"); len(values) > 0 {
			if len(values) != 1 {
				return nil, failure("SCHEMA")
			}
			n, e := decimal(values[0], OutputLimit)
			if e != nil {
				return nil, e
			}
			a.MaxOutputBytes = n
		}
	}
	limit := JSONLimit
	if appendRoute {
		limit = BinaryLimit
	}
	if readRoute {
		limit = 0
	}
	if r.ContentLength > int64(limit) {
		if readRoute {
			return nil, failure("SCHEMA")
		}
		return nil, failure("INPUT_BYTES")
	}
	if !readRoute {
		values := r.Header.Values("Content-Type")
		if len(values) != 1 {
			return nil, failure("SCHEMA")
		}
		ct := values[0]
		if appendRoute {
			if ct != "application/octet-stream" {
				return nil, failure("SCHEMA")
			}
		} else {
			if ct != "application/json" && !(strings.HasPrefix(ct, "application/json; ") && strings.EqualFold(strings.TrimPrefix(ct, "application/json; "), "charset=utf-8")) {
				return nil, failure("SCHEMA")
			}
		}
	}
	if appendRoute {
		rev := r.Header.Values("X-Protocolo-Expected-Revision")
		key := r.Header.Values("X-Protocolo-Key")
		if len(rev) != 1 || len(key) != 1 {
			return nil, failure("SCHEMA")
		}
		if strings.Contains(key[0], ",") {
			return nil, failure("SCHEMA")
		}
		n, e := decimal(rev[0], 128)
		if e != nil {
			return nil, e
		}
		a.ExpectedRevision = n
		if !retryKey(key[0]) {
			return nil, failure("INVALID_INPUT")
		}
		a.Key = key[0]
	}
	var reader io.Reader = bytes.NewReader(nil)
	if r.Body != nil {
		reader = r.Body
	}
	body, e := io.ReadAll(io.LimitReader(reader, int64(limit)+1))
	if e != nil {
		return nil, failure("SCHEMA")
	}
	if len(body) > limit {
		if readRoute {
			return nil, failure("SCHEMA")
		}
		return nil, failure("INPUT_BYTES")
	}
	if readRoute {
		return a, nil
	}
	if appendRoute {
		if body == nil {
			body = []byte{}
		}
		a.Content = body
		return a, nil
	}
	m, e2 := object(body)
	if e2 != nil {
		return nil, e2
	}
	if e2 = bodyArguments(a, m, p.units, unit); e2 != nil {
		return nil, e2
	}
	return a, nil
}

func route(r *http.Request) (*Request, *Error) {
	u := r.URL
	if u == nil || u.IsAbs() || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" || strings.Contains(u.Path, "%") {
		return nil, failure("NOT_FOUND")
	}
	s := strings.Split(u.Path, "/")
	if len(s) < 3 || s[0] != "" || s[1] != "v1" || s[2] != "cases" {
		return nil, failure("NOT_FOUND")
	}
	a := &Request{}
	if len(s) == 3 && r.Method == "POST" {
		a.Operation = "CREATE"
		return a, nil
	}
	if len(s) < 4 || !identifier(s[3]) {
		return nil, failure("NOT_FOUND")
	}
	a.CaseID = s[3]
	if len(s) == 4 && r.Method == "GET" {
		a.Operation = "GET"
		return a, nil
	}
	if len(s) == 5 && s[4] == "export" && r.Method == "GET" {
		a.Operation = "EXPORT"
		return a, nil
	}
	if len(s) == 5 && s[4] == "transfers" && r.Method == "POST" {
		a.Operation = "SEND"
		return a, nil
	}
	if len(s) == 7 && s[4] == "transfers" && identifier(s[5]) && r.Method == "POST" {
		if s[6] == "accept" {
			a.Operation = "ACCEPT"
		} else if s[6] == "cancel" {
			a.Operation = "CANCEL"
		} else {
			return nil, failure("NOT_FOUND")
		}
		a.TransferID = s[5]
		return a, nil
	}
	if len(s) >= 7 && s[4] == "documents" && identifier(s[5]) && s[6] == "versions" {
		a.DocumentID = s[5]
		if len(s) == 7 && r.Method == "POST" {
			a.Operation = "APPEND"
			return a, nil
		}
		if len(s) == 9 && s[8] == "content" && r.Method == "GET" {
			n, e := decimal(s[7], 8)
			if e != nil || n == 0 {
				return nil, failure("NOT_FOUND")
			}
			a.Operation = "READ_VERSION"
			a.Version = n
			return a, nil
		}
	}
	return nil, failure("NOT_FOUND")
}

func decimal(s string, max int) (int, *Error) {
	if s == "" || len(s) > 1 && s[0] == '0' {
		return 0, failure("SCHEMA")
	}
	for i := range s {
		if s[i] < '0' || s[i] > '9' {
			return 0, failure("SCHEMA")
		}
	}
	n, e := strconv.ParseUint(s, 10, 64)
	if e != nil || n > uint64(max) {
		return 0, failure("INVALID_INPUT")
	}
	return int(n), nil
}
func revision(v any) (int, *Error) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, failure("SCHEMA")
	}
	s := n.String()
	if s == "-0" || strings.ContainsAny(s, ".eE") {
		return 0, failure("SCHEMA")
	}
	if strings.HasPrefix(s, "-") {
		return 0, failure("INVALID_INPUT")
	}
	return decimal(s, 128)
}
func identifier(s string) bool {
	if len(s) < 1 || len(s) > 32 {
		return false
	}
	for i := range s {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || i > 0 && c == '-' {
			continue
		}
		return false
	}
	return true
}
func retryKey(s string) bool {
	if len(s) < 1 || len(s) > 64 {
		return false
	}
	for i := range s {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}
func textValue(s string) bool {
	if len(s) > 512 || strings.TrimSpace(s) == "" {
		return false
	}
	for _, c := range s {
		if c < 32 || c == 127 {
			return false
		}
	}
	return true
}
func keys(m map[string]any, want ...string) bool {
	if len(m) != len(want) {
		return false
	}
	for _, k := range want {
		if _, ok := m[k]; !ok {
			return false
		}
	}
	return true
}
func stringField(m map[string]any, k string) (string, *Error) {
	s, ok := m[k].(string)
	if !ok {
		return "", failure("SCHEMA")
	}
	return s, nil
}
func nullableString(m map[string]any, k string) (*string, *Error) {
	if m[k] == nil {
		return nil, nil
	}
	s, ok := m[k].(string)
	if !ok {
		return nil, failure("SCHEMA")
	}
	return &s, nil
}
func bodyArguments(a *Request, m map[string]any, units map[string]bool, unit string) *Error {
	switch a.Operation {
	case "CREATE":
		if !keys(m, "case_id", "title", "participants", "expected_revision", "key") {
			return failure("SCHEMA")
		}
	case "SEND":
		if !keys(m, "transfer_id", "destination_unit", "kind", "return_of", "reason", "expected_revision", "key") {
			return failure("SCHEMA")
		}
	case "ACCEPT", "CANCEL":
		if !keys(m, "expected_revision", "key") {
			return failure("SCHEMA")
		}
	default:
		return failure("SCHEMA")
	}
	n, e := revision(m["expected_revision"])
	if e != nil {
		return e
	}
	a.ExpectedRevision = n
	k, e := stringField(m, "key")
	if e != nil {
		return e
	}
	if !retryKey(k) {
		return failure("INVALID_INPUT")
	}
	a.Key = k
	if a.Operation == "CREATE" {
		id, e := stringField(m, "case_id")
		if e != nil {
			return e
		}
		title, e := stringField(m, "title")
		if e != nil {
			return e
		}
		vs, ok := m["participants"].([]any)
		if !ok {
			return failure("SCHEMA")
		}
		participants := make([]string, 0, len(vs))
		for _, v := range vs {
			s, ok := v.(string)
			if !ok {
				return failure("SCHEMA")
			}
			participants = append(participants, s)
		}
		if !identifier(id) || !textValue(title) || n != 0 || len(participants) < 2 || len(participants) > 8 {
			return failure("INVALID_INPUT")
		}
		hasUnit := false
		for i, s := range participants {
			if !units[s] || i > 0 && participants[i-1] >= s {
				return failure("INVALID_INPUT")
			}
			if s == unit {
				hasUnit = true
			}
		}
		if !hasUnit {
			return failure("INVALID_INPUT")
		}
		a.CaseID = id
		a.Title = title
		a.Participants = participants
	}
	if a.Operation == "SEND" {
		id, e := stringField(m, "transfer_id")
		if e != nil {
			return e
		}
		dest, e := stringField(m, "destination_unit")
		if e != nil {
			return e
		}
		kind, e := stringField(m, "kind")
		if e != nil {
			return e
		}
		ret, e := nullableString(m, "return_of")
		if e != nil {
			return e
		}
		reason, e := nullableString(m, "reason")
		if e != nil {
			return e
		}
		if !identifier(id) || !units[dest] {
			return failure("INVALID_INPUT")
		}
		if kind == "FORWARD" {
			if ret != nil || reason != nil {
				return failure("INVALID_INPUT")
			}
		} else if kind == "RETURN" {
			if ret == nil || reason == nil || !identifier(*ret) || !textValue(*reason) {
				return failure("INVALID_INPUT")
			}
		} else {
			return failure("INVALID_INPUT")
		}
		a.TransferID = id
		a.DestinationUnit = dest
		a.Kind = kind
		a.ReturnOf = ret
		a.Reason = reason
	}
	return nil
}
