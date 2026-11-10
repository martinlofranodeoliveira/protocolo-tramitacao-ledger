package protocol_test

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
)

const shaV1 = "c0952f6a0dee8b4de59f19b330e8073ed0f41aed135f4f18fb746278c7373f94"
const shaV2 = "0889d29ad9f7917260b9b916efe722be2efa55f64802d1080c15f7df12703483"
const manifestV2 = "e6f68eafc03e7156da8e86567fde9c77999891fb94ec745269bbc27e44e57e49"
const emptyManifest = "37517e5f3dc66819f61f5a7bb8ace1921282415f10551d2defa5c3eb0985b570"

func TestLiteralLifecycleOldReceiptsReturnAndBinaryRetention(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	append1 := p.AppendDocumentCommand{CaseID: "C1", Key: "add-v1", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{'A', 0, '\n'}}
	original1 := e.apply(t, e.store, "actor-a", append1)
	e.apply(t, e.store, "actor-a", p.SendCommand{CaseID: "C1", Key: "send-t1", ExpectedRevision: 2, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
	v := e.view(t, e.store, "actor-c", "C1")
	check(t, number(t, v, "revision") == 3 && v["custodian_unit"] == "A" && v["pending_transfer"] != nil, "send must retain source custody")
	e.apply(t, e.store, "actor-a", p.CancelCommand{CaseID: "C1", Key: "cancel-t1", ExpectedRevision: 3, TransferID: "T1"})
	e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: "add-v2", ExpectedRevision: 4, DocumentID: "D1", Content: []byte{'B', 0, '\n'}})
	send2 := p.SendCommand{CaseID: "C1", Key: "send-t2", ExpectedRevision: 5, TransferID: "T2", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")}
	original2 := e.apply(t, e.store, "actor-a", send2)
	literal := map[string]any{"schema": "protocolo-receipt/1", "case_id": "C1", "actor_id": "actor-a", "actor_unit": "A", "operation": "SEND", "event_seq": 6, "revision": 6, "custodian_unit": "A", "pending_transfer_id": "T2", "transfer_id": "T2", "transfer_state": "PENDING", "document_id": nil, "document_version": nil, "document_sha256": nil, "document_size": nil, "manifest_sha256": manifestV2}
	expected, err := json.Marshal(literal)
	noErr(t, err)
	expected = append(expected, '\n')
	check(t, bytes.Equal(original2.ReceiptJSON, expected), "pre-source literal SEND receipt differs")
	accept2 := p.AcceptCommand{CaseID: "C1", Key: "accept-t2", ExpectedRevision: 6, TransferID: "T2"}
	originalAck := e.apply(t, e.store, "actor-b", accept2)
	v = e.view(t, e.store, "auditor-c", "C1")
	check(t, number(t, v, "revision") == 7 && v["custodian_unit"] == "B" && v["pending_transfer"] == nil, "ACK must transfer custody atomically")
	r := e.apply(t, e.store, "actor-a", append1)
	check(t, r.Replayed && bytes.Equal(r.ReceiptJSON, original1.ReceiptJSON), "old document receipt must replay before current custody/CAS")
	e.apply(t, e.store, "actor-b", p.SendCommand{CaseID: "C1", Key: "return-t3", ExpectedRevision: 7, TransferID: "T3", DestinationUnit: "A", Kind: p.TransferKind("RETURN"), ReturnOf: ptr("T2"), Reason: ptr("sintetico")})
	v = e.view(t, e.store, "actor-a", "C1")
	check(t, number(t, v, "revision") == 8 && v["custodian_unit"] == "B", "RETURN is a new pending transfer")
	e.apply(t, e.store, "actor-a", p.AcceptCommand{CaseID: "C1", Key: "accept-t3", ExpectedRevision: 8, TransferID: "T3"})
	before := e.databaseValueSnapshot(t)
	for _, item := range []struct {
		actor string
		cmd   p.Command
		raw   []byte
	}{{"actor-a", send2, original2.ReceiptJSON}, {"actor-b", accept2, originalAck.ReceiptJSON}} {
		result := e.apply(t, e.store, item.actor, item.cmd)
		check(t, result.Replayed && bytes.Equal(result.ReceiptJSON, item.raw), "old exact receipt changed after later custody")
	}
	check(t, e.databaseValueSnapshot(t) == before, "replay must not mutate relational state")
	fresh, _ := e.newStore(t, nil, e.cfg)
	v = e.view(t, fresh, "actor-c", "C1")
	check(t, number(t, v, "revision") == 9 && v["custodian_unit"] == "A" && v["pending_transfer"] == nil, "fresh connection did not retain final custody")
	exported := e.export(t, fresh, "auditor-c", "C1")
	check(t, len(list(t, exported["events"])) == 9, "literal event count")
	transfers := list(t, exported["transfers"])
	check(t, len(transfers) == 3, "return must not overwrite previous transfer")
	states := []string{}
	for _, row := range transfers {
		states = append(states, mapValue(t, row)["state"].(string))
	}
	check(t, reflect.DeepEqual(states, []string{"CANCELLED", "ACCEPTED", "ACCEPTED"}), "terminal transfer history changed")
	versions := list(t, exported["document_versions"])
	check(t, len(versions) == 2, "old versions must remain retained")
	for i, want := range [][]byte{{'A', 0, '\n'}, {'B', 0, '\n'}} {
		content, err := fresh.ReadVersion(e.ctx, e.tokens["auditor-c"], "C1", "D1", i+1)
		noErr(t, err)
		check(t, bytes.Equal(content.Bytes, want), "exact binary historical version lost")
		meta := object(t, content.Metadata)
		keys(t, meta, versionKeys)
		check(t, meta["sha256"] == digest(want) && number(t, meta, "size") == 3, "independent SHA/size oracle")
	}
}

func TestEmptyManifestArraysAndMandatoryNullReceiptFields(t *testing.T) {
	e := newEnvironment(t, nil, true)
	r := e.apply(t, e.store, "actor-a", p.CreateCommand{CaseID: "C0", Key: "create", ExpectedRevision: 0, Title: "zero docs", Participants: []string{"B", "A", "C"}})
	receipt := parsedReceipt(t, r.ReceiptJSON)
	for _, key := range []string{"document_id", "document_version", "document_size", "document_sha256", "transfer_id", "transfer_state", "manifest_sha256", "pending_transfer_id"} {
		check(t, receipt[key] == nil, "non-applicable receipt field must be present null")
	}
	v := e.view(t, e.store, "actor-a", "C0")
	check(t, len(list(t, v["documents"])) == 0 && v["pending_transfer"] == nil, "initial arrays/pending DTO")
	exported := e.export(t, e.store, "auditor-c", "C0")
	check(t, len(list(t, exported["transfers"])) == 0 && len(list(t, exported["document_versions"])) == 0, "export empty arrays must not be null")
	send := e.apply(t, e.store, "actor-a", p.SendCommand{CaseID: "C0", Key: "send", ExpectedRevision: 1, TransferID: "T0", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
	receipt = parsedReceipt(t, send.ReceiptJSON)
	check(t, receipt["manifest_sha256"] == emptyManifest, "empty manifest exact SHA")
	v = e.view(t, e.store, "actor-b", "C0")
	pending := mapValue(t, v["pending_transfer"])
	keys(t, pending, transferKeys)
	check(t, len(list(t, pending["manifest"])) == 0 && pending["manifest_sha256"] == emptyManifest, "manifest []+LF is not null")
}

func TestSDKAuthorizationAndClosedNoStateErrors(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	before := e.databaseValueSnapshot(t)
	for _, token := range []string{"", strings.Repeat("a", 63), strings.Repeat("a", 65), strings.Repeat("A", 64), strings.Repeat("g", 64), strings.Repeat("0", 64)} {
		_, err := e.store.GetCase(e.ctx, token, "C1", outputCap)
		errorCode(t, err, "UNAUTHENTICATED", 401)
	}
	for _, id := range []string{"C1", "absent"} {
		_, err := e.store.GetCase(e.ctx, e.tokens["outsider-x"], id, outputCap)
		errorCode(t, err, "NOT_FOUND", 404)
		_, err = e.store.ExportCase(e.ctx, e.tokens["outsider-x"], id, outputCap)
		errorCode(t, err, "NOT_FOUND", 404)
		_, err = e.store.ReadVersion(e.ctx, e.tokens["outsider-x"], id, "D1", 1)
		errorCode(t, err, "NOT_FOUND", 404)
		_, err = e.store.Execute(e.ctx, e.tokens["outsider-x"], p.SendCommand{CaseID: id, Key: "guessed-old", ExpectedRevision: 1, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
		errorCode(t, err, "NOT_FOUND", 404)
	}
	e.view(t, e.store, "auditor-c", "C1")
	_, err := e.store.Execute(e.ctx, e.tokens["auditor-c"], p.AppendDocumentCommand{CaseID: "C1", Key: "readonly", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{}})
	errorCode(t, err, "READ_ONLY", 403)
	check(t, e.databaseValueSnapshot(t) == before, "authorization denials mutated database")
	e.apply(t, e.store, "actor-a", p.SendCommand{CaseID: "C1", Key: "send", ExpectedRevision: 1, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
	before = e.databaseValueSnapshot(t)
	for _, actor := range []string{"actor-a", "actor-c"} {
		_, err = e.store.Execute(e.ctx, e.tokens[actor], p.AcceptCommand{CaseID: "C1", Key: "wrong-dest", ExpectedRevision: 2, TransferID: "T1"})
		errorCode(t, err, "DESTINATION_AUTHORITY", 403)
	}
	_, err = e.store.Execute(e.ctx, e.tokens["actor-b"], p.CancelCommand{CaseID: "C1", Key: "wrong-origin", ExpectedRevision: 2, TransferID: "T1"})
	errorCode(t, err, "CUSTODY_AUTHORITY", 403)
	check(t, e.databaseValueSnapshot(t) == before, "authority denials mutated database")
}

func TestIdempotencyFingerprintBeforeStaleCASAndActorScope(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	cmd := p.AppendDocumentCommand{CaseID: "C1", Key: "same", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{1}}
	first := e.apply(t, e.store, "actor-a", cmd)
	before := e.databaseValueSnapshot(t)
	changed := cmd
	changed.Content = []byte{2}
	_, err := e.store.Execute(e.ctx, e.tokens["actor-a"], changed)
	errorCode(t, err, "KEY_CONFLICT", 409)
	_, err = e.store.Execute(e.ctx, e.tokens["actor-a"], p.SendCommand{CaseID: "C1", Key: "same", ExpectedRevision: 1, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
	errorCode(t, err, "KEY_CONFLICT", 409)
	stale := cmd
	stale.Key = "new-stale"
	_, err = e.store.Execute(e.ctx, e.tokens["actor-a"], stale)
	errorCode(t, err, "STALE_REVISION", 409)
	replay := e.apply(t, e.store, "actor-a", cmd)
	check(t, replay.Replayed && bytes.Equal(replay.ReceiptJSON, first.ReceiptJSON), "replay must precede stale CAS")
	check(t, e.databaseValueSnapshot(t) == before, "key/stale errors or replay mutated DB")
	_, err = e.store.Execute(e.ctx, e.tokens["actor-b"], p.AppendDocumentCommand{CaseID: "C1", Key: "same", ExpectedRevision: 2, DocumentID: "D2", Content: []byte{2}})
	errorCode(t, err, "CUSTODY_AUTHORITY", 403)
	different := e.apply(t, e.store, "actor-a2", p.AppendDocumentCommand{CaseID: "C1", Key: "same", ExpectedRevision: 2, DocumentID: "D2", Content: []byte{2}})
	check(t, !different.Replayed, "same-unit distinct actor collided with original actor key scope")
}

func TestPendingMutationAndReturnLineageFailuresAreAtomic(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	e.apply(t, e.store, "actor-a", p.SendCommand{CaseID: "C1", Key: "send", ExpectedRevision: 1, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
	before := e.databaseValueSnapshot(t)
	_, err := e.store.Execute(e.ctx, e.tokens["actor-a"], p.SendCommand{CaseID: "C1", Key: "second", ExpectedRevision: 2, TransferID: "T2", DestinationUnit: "C", Kind: p.TransferKind("FORWARD")})
	errorCode(t, err, "PENDING_EXISTS", 409)
	_, err = e.store.Execute(e.ctx, e.tokens["actor-a"], p.AppendDocumentCommand{CaseID: "C1", Key: "pending-edit", ExpectedRevision: 2, DocumentID: "D1", Content: []byte{1}})
	errorCode(t, err, "DOCUMENT_PENDING", 409)
	check(t, e.databaseValueSnapshot(t) == before, "pending denials changed state")
	e.apply(t, e.store, "actor-b", p.AcceptCommand{CaseID: "C1", Key: "ack", ExpectedRevision: 2, TransferID: "T1"})
	before = e.databaseValueSnapshot(t)
	_, err = e.store.Execute(e.ctx, e.tokens["actor-b"], p.SendCommand{CaseID: "C1", Key: "bad-return", ExpectedRevision: 3, TransferID: "T3", DestinationUnit: "C", Kind: p.TransferKind("RETURN"), ReturnOf: ptr("T1"), Reason: ptr("sintetico")})
	errorCode(t, err, "RETURN_LINEAGE", 409)
	check(t, e.databaseValueSnapshot(t) == before, "invalid RETURN mutated state")
}

func TestConfigurationDuplicateBindingsRejectedBeforeNamespaceCreation(t *testing.T) {
	e := newEnvironment(t, nil, false)
	variants := []p.Config{}
	actor := cloneConfig(e.cfg)
	entry := actor.Credentials[0]
	entry.UnitID = "B"
	entry.TokenSHA256[0] ^= 255
	actor.Credentials = append(actor.Credentials, entry)
	variants = append(variants, actor)
	hash := cloneConfig(e.cfg)
	entry = hash.Credentials[0]
	entry.ActorID = "other"
	hash.Credentials = append(hash.Credentials, entry)
	variants = append(variants, hash)
	role := cloneConfig(e.cfg)
	role.Credentials[0].Role = p.Role("ADMIN")
	variants = append(variants, role)
	for _, cfg := range variants {
		err := p.InitializeNew(e.ctx, e.admin, cfg)
		errorCode(t, err, "SCHEMA", 400)
		var absent bool
		noErr(t, e.admin.QueryRow(e.ctx, "SELECT to_regnamespace('protocol_v1') IS NULL").Scan(&absent))
		check(t, absent, "invalid config created namespace")
	}
}

func TestConfigurationAndReturnedInputsAreDetached(t *testing.T) {
	e := newEnvironment(t, nil, true)
	cfg := cloneConfig(e.cfg)
	for i, j := 0, len(cfg.Units)-1; i < j; i, j = i+1, j-1 {
		cfg.Units[i], cfg.Units[j] = cfg.Units[j], cfg.Units[i]
	}
	for i, j := 0, len(cfg.Credentials)-1; i < j; i, j = i+1, j-1 {
		cfg.Credentials[i], cfg.Credentials[j] = cfg.Credentials[j], cfg.Credentials[i]
	}
	store, _ := e.newStore(t, nil, cfg)
	for i := range cfg.Units {
		cfg.Units[i] = "Q"
	}
	for i := range cfg.Credentials {
		cfg.Credentials[i].UnitID = "X"
		cfg.Credentials[i].Role = p.Role("AUDITOR")
		cfg.Credentials[i].ActorID = "mutated"
		cfg.Credentials[i].TokenSHA256[0] ^= 255
	}
	participants := []string{"C", "B", "A"}
	e.apply(t, store, "actor-a", p.CreateCommand{CaseID: "C1", Key: "create", ExpectedRevision: 0, Title: "sintetico", Participants: participants})
	participants[0] = "X"
	body := []byte{'A', 0, '\n'}
	r := e.apply(t, store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: "doc", ExpectedRevision: 1, DocumentID: "D1", Content: body})
	saved := append([]byte(nil), r.ReceiptJSON...)
	body[0] = 'X'
	r.ReceiptJSON[0] = 'X'
	content, err := store.ReadVersion(e.ctx, e.tokens["actor-c"], "C1", "D1", 1)
	noErr(t, err)
	check(t, bytes.Equal(content.Bytes, []byte{'A', 0, '\n'}), "input slice wrote through into stored bytes")
	content.Bytes[0] = 'X'
	next, err := store.ReadVersion(e.ctx, e.tokens["actor-c"], "C1", "D1", 1)
	noErr(t, err)
	check(t, bytes.Equal(next.Bytes, []byte{'A', 0, '\n'}), "returned bytes wrote through into stored version")
	view, err := store.GetCase(e.ctx, e.tokens["actor-a"], "C1", outputCap)
	noErr(t, err)
	changeStringSlice(t, &view, "participants")
	v := e.view(t, store, "actor-c", "C1")
	check(t, reflect.DeepEqual(list(t, v["participants"]), []any{"A", "B", "C"}), "participant input/output aliases retained state")
	replay := e.apply(t, store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: "doc", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{'A', 0, '\n'}})
	check(t, replay.Replayed && bytes.Equal(replay.ReceiptJSON, saved), "caller receipt mutation damaged retained original")
}
