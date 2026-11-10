package protocol_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	p "github.com/martinlofranodeoliveira/protocolo-tramitacao-ledger/protocol"
)

func TestDefaultCapsAndZeroCreateAdmission(t *testing.T) {
	caps := p.DefaultCaps()
	check(t, caps.MaxCases == 16 && caps.MaxEvents == 128 && caps.MaxDocuments == 16 && caps.MaxVersions == 8 && caps.MaxVersionBytes == 262144 && caps.MaxCaseBytes == 2097152 && caps.MaxTotalBytes == 16777216, "DefaultCaps fixed domain")
	for _, variant := range []struct {
		name, code string
		adjust     func(*p.Caps)
	}{{"cases", "CASE_BUDGET", func(c *p.Caps) { c.MaxCases = 0 }}, {"events", "EVENT_BUDGET", func(c *p.Caps) { c.MaxEvents = 0 }}} {
		t.Run(variant.name, func(t *testing.T) {
			e := newEnvironment(t, variant.adjust, true)
			before := e.databaseValueSnapshot(t)
			_, err := e.store.Execute(e.ctx, e.tokens["actor-a"], p.CreateCommand{CaseID: "C1", Key: "create", ExpectedRevision: 0, Title: "sintetico", Participants: []string{"A", "B"}})
			errorCode(t, err, variant.code, 422)
			check(t, e.databaseValueSnapshot(t) == before, "zero budget created state")
		})
	}
}

func TestNilAndEmptyFilesAreValidNonNullZeroBytesUnderZeroByteCaps(t *testing.T) {
	e := newEnvironment(t, func(c *p.Caps) { c.MaxVersionBytes = 0; c.MaxCaseBytes = 0; c.MaxTotalBytes = 0 }, true)
	e.create(t, "C1")
	for index, body := range [][]byte{nil, {}} {
		e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: fmt.Sprintf("zero-%d", index), ExpectedRevision: index + 1, DocumentID: "D0", Content: body})
	}
	for version := 1; version <= 2; version++ {
		content, err := e.store.ReadVersion(e.ctx, e.tokens["actor-c"], "C1", "D0", version)
		noErr(t, err)
		check(t, len(content.Bytes) == 0, "zero bytes changed")
		meta := object(t, content.Metadata)
		check(t, number(t, meta, "size") == 0 && meta["sha256"] == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "empty file must have genuine zero-byte hash")
	}
	before := e.databaseValueSnapshot(t)
	_, err := e.store.Execute(e.ctx, e.tokens["actor-a"], p.AppendDocumentCommand{CaseID: "C1", Key: "one-byte", ExpectedRevision: 3, DocumentID: "D1", Content: []byte{1}})
	errorCode(t, err, "BYTE_BUDGET", 422)
	check(t, e.databaseValueSnapshot(t) == before, "byte budget rejection changed state")
}

func TestHardVersionByteBoundaryAndDetachedInput(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	body := bytes.Repeat([]byte{0x7f}, 262144)
	want := append([]byte(nil), body...)
	e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: "exact", ExpectedRevision: 1, DocumentID: "D1", Content: body})
	body[0] = 0
	got, err := e.store.ReadVersion(e.ctx, e.tokens["actor-b"], "C1", "D1", 1)
	noErr(t, err)
	check(t, bytes.Equal(got.Bytes, want), "hard bound accepted bytes not retained exactly")
	before := e.databaseValueSnapshot(t)
	_, err = e.store.Execute(e.ctx, e.tokens["actor-a"], p.AppendDocumentCommand{CaseID: "C1", Key: "over", ExpectedRevision: 2, DocumentID: "D2", Content: make([]byte, 262145)})
	errorCode(t, err, "INPUT_BYTES", 413)
	check(t, e.databaseValueSnapshot(t) == before, "hard over-limit input mutated state")
}

func TestRetainedVersionAndByteBudgetsCountAllHistory(t *testing.T) {
	e := newEnvironment(t, func(c *p.Caps) { c.MaxVersionBytes = 2; c.MaxCaseBytes = 16; c.MaxTotalBytes = 16 }, true)
	e.create(t, "C1")
	for version := 1; version <= 8; version++ {
		e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: fmt.Sprintf("v-%d", version), ExpectedRevision: version, DocumentID: "D1", Content: []byte{byte(version), 0}})
	}
	before := e.databaseValueSnapshot(t)
	_, err := e.store.Execute(e.ctx, e.tokens["actor-a"], p.AppendDocumentCommand{CaseID: "C1", Key: "v9", ExpectedRevision: 9, DocumentID: "D1", Content: []byte{9, 0}})
	errorCode(t, err, "VERSION_BUDGET", 422)
	check(t, e.databaseValueSnapshot(t) == before, "ninth version changed old versions")
	e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: "zero-new-doc", ExpectedRevision: 9, DocumentID: "D2", Content: []byte{}})
	before = e.databaseValueSnapshot(t)
	_, err = e.store.Execute(e.ctx, e.tokens["actor-a"], p.AppendDocumentCommand{CaseID: "C1", Key: "over-history-bytes", ExpectedRevision: 10, DocumentID: "D2", Content: []byte{1}})
	errorCode(t, err, "BYTE_BUDGET", 422)
	check(t, e.databaseValueSnapshot(t) == before, "historical bytes were discarded from admission")
	exported := e.export(t, e.store, "actor-c", "C1")
	check(t, len(list(t, exported["document_versions"])) == 9, "all eight versions plus empty new document must remain")
	for _, version := range []int{1, 8} {
		got, err := e.store.ReadVersion(e.ctx, e.tokens["actor-b"], "C1", "D1", version)
		noErr(t, err)
		check(t, bytes.Equal(got.Bytes, []byte{byte(version), 0}), "old version changed at capacity")
	}
}

func TestZeroDocumentAndVersionCountsDoNotMeanDefaults(t *testing.T) {
	for _, variant := range []struct {
		name, code string
		adjust     func(*p.Caps)
	}{{"documents", "DOCUMENT_BUDGET", func(c *p.Caps) { c.MaxDocuments = 0 }}, {"versions", "VERSION_BUDGET", func(c *p.Caps) { c.MaxVersions = 0 }}} {
		t.Run(variant.name, func(t *testing.T) {
			e := newEnvironment(t, variant.adjust, true)
			e.create(t, "C1")
			before := e.databaseValueSnapshot(t)
			_, err := e.store.Execute(e.ctx, e.tokens["actor-a"], p.AppendDocumentCommand{CaseID: "C1", Key: "blocked", ExpectedRevision: 1, DocumentID: "D1", Content: []byte{}})
			errorCode(t, err, variant.code, 422)
			check(t, e.databaseValueSnapshot(t) == before, "zero cardinality cap was treated as default")
		})
	}
}

func TestSmallTerminalReservationAndReplayAtEventCap(t *testing.T) {
	t.Run("no stranded pending", func(t *testing.T) {
		e := newEnvironment(t, func(c *p.Caps) { c.MaxEvents = 2 }, true)
		e.create(t, "C1")
		before := e.databaseValueSnapshot(t)
		_, err := e.store.Execute(e.ctx, e.tokens["actor-a"], p.SendCommand{CaseID: "C1", Key: "stranded", ExpectedRevision: 1, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
		errorCode(t, err, "EVENT_BUDGET", 422)
		check(t, e.databaseValueSnapshot(t) == before, "Send consumed reserved terminal capacity")
	})
	t.Run("exact terminal and replay", func(t *testing.T) {
		e := newEnvironment(t, func(c *p.Caps) { c.MaxCases = 1; c.MaxEvents = 3 }, true)
		e.create(t, "C1")
		send := p.SendCommand{CaseID: "C1", Key: "send", ExpectedRevision: 1, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")}
		original := e.apply(t, e.store, "actor-a", send)
		e.apply(t, e.store, "actor-b", p.AcceptCommand{CaseID: "C1", Key: "ack", ExpectedRevision: 2, TransferID: "T1"})
		before := e.databaseValueSnapshot(t)
		again := e.apply(t, e.store, "actor-a", send)
		check(t, again.Replayed && bytes.Equal(again.ReceiptJSON, original.ReceiptJSON), "cap blocked exact retained replay")
		_, err := e.store.Execute(e.ctx, e.tokens["actor-b"], p.AppendDocumentCommand{CaseID: "C1", Key: "over-event", ExpectedRevision: 3, DocumentID: "D1", Content: []byte{}})
		errorCode(t, err, "EVENT_BUDGET", 422)
		check(t, e.databaseValueSnapshot(t) == before, "over-cap transition or replay changed state")
	})
}

func TestLiteralRevision126127128TerminalReservation(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	var first p.MutationResult
	for i := 0; i < 125; i++ {
		r := e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: fmt.Sprintf("fill-%03d", i), ExpectedRevision: i + 1, DocumentID: fmt.Sprintf("D%02d", i/8), Content: []byte{}})
		if i == 0 {
			first = r
		}
	}
	v := e.view(t, e.store, "actor-a", "C1")
	check(t, number(t, v, "revision") == 126, "literal preterminal revision")
	e.apply(t, e.store, "actor-a", p.SendCommand{CaseID: "C1", Key: "last-send", ExpectedRevision: 126, TransferID: "T1", DestinationUnit: "B", Kind: p.TransferKind("FORWARD")})
	e.apply(t, e.store, "actor-b", p.AcceptCommand{CaseID: "C1", Key: "last-ack", ExpectedRevision: 127, TransferID: "T1"})
	v = e.view(t, e.store, "actor-c", "C1")
	check(t, number(t, v, "revision") == 128 && v["custodian_unit"] == "B" && v["pending_transfer"] == nil, "reserved terminal event must remain possible")
	replay := e.apply(t, e.store, "actor-a", p.AppendDocumentCommand{CaseID: "C1", Key: "fill-000", ExpectedRevision: 1, DocumentID: "D00", Content: []byte{}})
	check(t, replay.Replayed && bytes.Equal(replay.ReceiptJSON, first.ReceiptJSON), "old replay lost at full event budget")
	before := e.databaseValueSnapshot(t)
	_, err := e.store.Execute(e.ctx, e.tokens["actor-b"], p.AppendDocumentCommand{CaseID: "C1", Key: "over", ExpectedRevision: 128, DocumentID: "D15", Content: []byte{}})
	errorCode(t, err, "EVENT_BUDGET", 422)
	check(t, e.databaseValueSnapshot(t) == before, "over128 transition altered state")
}

func TestReadOutputCapsZeroExactAndOneLess(t *testing.T) {
	e := newEnvironment(t, nil, true)
	e.create(t, "C1")
	view, err := e.store.GetCase(e.ctx, e.tokens["actor-a"], "C1", outputCap)
	noErr(t, err)
	canonical, err := json.Marshal(object(t, view))
	noErr(t, err)
	n := len(canonical) + 1
	_, err = e.store.GetCase(e.ctx, e.tokens["actor-a"], "C1", n)
	noErr(t, err)
	failed, err := e.store.GetCase(e.ctx, e.tokens["actor-a"], "C1", n-1)
	errorCode(t, err, "OUTPUT_BYTES", 422)
	check(t, reflect.ValueOf(failed).IsZero(), "failed read returned partial DTO")
	failed, err = e.store.GetCase(e.ctx, e.tokens["actor-a"], "C1", 0)
	errorCode(t, err, "OUTPUT_BYTES", 422)
	check(t, reflect.ValueOf(failed).IsZero(), "zero cap returned data")
	exported, err := e.store.ExportCase(e.ctx, e.tokens["actor-a"], "C1", outputCap)
	noErr(t, err)
	canonical, err = json.Marshal(object(t, exported))
	noErr(t, err)
	n = len(canonical) + 1
	_, err = e.store.ExportCase(e.ctx, e.tokens["actor-a"], "C1", n)
	noErr(t, err)
	noExport, err := e.store.ExportCase(e.ctx, e.tokens["actor-a"], "C1", n-1)
	errorCode(t, err, "OUTPUT_BYTES", 422)
	check(t, reflect.ValueOf(noExport).IsZero(), "export cap returned partial DTO")
	_, err = e.store.ExportCase(e.ctx, e.tokens["outsider-x"], "C1", 0)
	errorCode(t, err, "NOT_FOUND", 404)
}
