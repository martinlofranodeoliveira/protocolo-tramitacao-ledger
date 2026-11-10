package protocol

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

//go:embed schema.sql
var schemaSQL string

type Store struct {
	conn *pgx.Conn
	cfg  canonicalConfig
}

func InitializeNew(ctx context.Context, admin *pgx.Conn, cfg Config) error {
	canonCfg, err := validateAndDetachConfig(cfg)
	if err != nil {
		return err
	}
	if admin == nil || admin.IsClosed() {
		return newLedgerError(ErrCodeDBFailure)
	}
	if admin.PgConn().IsBusy() || admin.PgConn().TxStatus() != 'I' {
		return newLedgerError(ErrCodeDBBusy)
	}

	tx, err := admin.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return classifyDBError(err)
	}
	committed := false
	defer func() {
		if !committed {
			rollbackTx(admin, tx)
		}
	}()

	var existingCount int
	err = tx.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM pg_catalog.pg_class c
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = current_schema()
		  AND c.relname IN (
			'protocol_meta', 'global_state', 'units', 'credentials',
			'cases', 'case_participants', 'document_versions',
			'transfers', 'transfer_manifest_items', 'events', 'receipts'
		  )
	`).Scan(&existingCount)
	if err != nil {
		return classifyDBError(err)
	}
	if existingCount > 0 {
		return newLedgerError(ErrCodeDBFailure)
	}

	if _, err := tx.Exec(ctx, schemaSQL); err != nil {
		return classifyDBError(err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO protocol_meta (
			id, schema_version, max_cases, max_events, max_documents,
			max_versions, max_version_bytes, max_case_bytes, max_total_bytes, config_sha256
		) VALUES (1, 1, $1, $2, $3, $4, $5, $6, $7, $8)
	`,
		canonCfg.caps.MaxCases,
		canonCfg.caps.MaxEvents,
		canonCfg.caps.MaxDocuments,
		canonCfg.caps.MaxVersions,
		canonCfg.caps.MaxVersionBytes,
		canonCfg.caps.MaxCaseBytes,
		canonCfg.caps.MaxTotalBytes,
		canonCfg.configSHA256[:],
	)
	if err != nil {
		return classifyDBError(err)
	}

	if _, err := tx.Exec(ctx, `INSERT INTO global_state (id, case_count, total_bytes) VALUES (1, 0, 0)`); err != nil {
		return classifyDBError(err)
	}

	for _, u := range canonCfg.units {
		if _, err := tx.Exec(ctx, `INSERT INTO units (unit_id) VALUES ($1)`, u); err != nil {
			return classifyDBError(err)
		}
	}

	for _, cred := range canonCfg.credentials {
		_, err := tx.Exec(ctx,
			`INSERT INTO credentials (actor_id, unit_id, role, token_sha256) VALUES ($1, $2, $3, $4)`,
			cred.ActorID, cred.UnitID, string(cred.Role), cred.TokenSHA256[:],
		)
		if err != nil {
			return classifyDBError(err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return classifyCommitError(admin, err)
	}
	committed = true
	return nil
}

func NewStore(ctx context.Context, conn *pgx.Conn, cfg Config) (*Store, error) {
	canonCfg, err := validateAndDetachConfig(cfg)
	if err != nil {
		return nil, err
	}
	if conn == nil || conn.IsClosed() {
		return nil, newLedgerError(ErrCodeDBFailure)
	}
	if conn.PgConn().IsBusy() || conn.PgConn().TxStatus() != 'I' {
		return nil, newLedgerError(ErrCodeDBBusy)
	}

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return nil, classifyDBError(err)
	}
	defer rollbackTx(conn, tx)

	var schemaVer int
	var dbCaps Caps
	var dbCfgHash []byte
	err = tx.QueryRow(ctx, `
		SELECT schema_version, max_cases, max_events, max_documents,
		       max_versions, max_version_bytes, max_case_bytes, max_total_bytes, config_sha256
		FROM protocol_meta WHERE id = 1
	`).Scan(
		&schemaVer,
		&dbCaps.MaxCases,
		&dbCaps.MaxEvents,
		&dbCaps.MaxDocuments,
		&dbCaps.MaxVersions,
		&dbCaps.MaxVersionBytes,
		&dbCaps.MaxCaseBytes,
		&dbCaps.MaxTotalBytes,
		&dbCfgHash,
	)
	if err != nil {
		return nil, classifyReopenError(err)
	}
	if schemaVer != 1 || dbCaps != canonCfg.caps || !bytes.Equal(dbCfgHash, canonCfg.configSHA256[:]) {
		return nil, newLedgerError(ErrCodeDBFailure)
	}

	var globalID int
	if err := tx.QueryRow(ctx, `SELECT id FROM global_state WHERE id = 1`).Scan(&globalID); err != nil {
		return nil, classifyReopenError(err)
	}

	uRows, err := tx.Query(ctx, `SELECT unit_id FROM units ORDER BY unit_id COLLATE "C" ASC`)
	if err != nil {
		return nil, classifyReopenError(err)
	}
	dbUnits := make([]string, 0, len(canonCfg.units))
	for uRows.Next() {
		var u string
		if err := uRows.Scan(&u); err != nil {
			uRows.Close()
			return nil, classifyReopenError(err)
		}
		dbUnits = append(dbUnits, u)
	}
	if err := uRows.Err(); err != nil {
		uRows.Close()
		return nil, classifyReopenError(err)
	}
	uRows.Close()
	if len(dbUnits) != len(canonCfg.units) {
		return nil, newLedgerError(ErrCodeDBFailure)
	}
	for i := range dbUnits {
		if dbUnits[i] != canonCfg.units[i] {
			return nil, newLedgerError(ErrCodeDBFailure)
		}
	}

	cRows, err := tx.Query(ctx, `SELECT actor_id, unit_id, role, token_sha256 FROM credentials ORDER BY actor_id COLLATE "C" ASC`)
	if err != nil {
		return nil, classifyReopenError(err)
	}
	dbCreds := make([]Credential, 0, len(canonCfg.credentials))
	for cRows.Next() {
		var c Credential
		var roleStr string
		var digest []byte
		if err := cRows.Scan(&c.ActorID, &c.UnitID, &roleStr, &digest); err != nil {
			cRows.Close()
			return nil, classifyReopenError(err)
		}
		if len(digest) != 32 {
			cRows.Close()
			return nil, newLedgerError(ErrCodeDBFailure)
		}
		copy(c.TokenSHA256[:], digest)
		c.Role = Role(roleStr)
		dbCreds = append(dbCreds, c)
	}
	if err := cRows.Err(); err != nil {
		cRows.Close()
		return nil, classifyReopenError(err)
	}
	cRows.Close()
	if len(dbCreds) != len(canonCfg.credentials) {
		return nil, newLedgerError(ErrCodeDBFailure)
	}
	for i := range dbCreds {
		if dbCreds[i] != canonCfg.credentials[i] {
			return nil, newLedgerError(ErrCodeDBFailure)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, classifyReopenError(err)
	}

	return &Store{
		conn: conn,
		cfg:  canonCfg,
	}, nil
}

func (s *Store) GetCase(ctx context.Context, bearer, caseID string, maxOutputBytes int) (CaseView, error) {
	if s == nil || s.conn == nil || s.conn.IsClosed() {
		return CaseView{}, newLedgerError(ErrCodeDBFailure)
	}
	actor, err := s.authenticate(bearer)
	if err != nil {
		return CaseView{}, err
	}
	if !validateIdentifier(caseID) || maxOutputBytes < 0 || maxOutputBytes > HardMaxOutputBytes {
		return CaseView{}, newLedgerError(ErrCodeInvalidInput)
	}

	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return CaseView{}, classifyDBError(err)
	}
	defer rollbackTx(s.conn, tx)

	view, err := loadCaseViewTx(ctx, tx, caseID, actor.unitID)
	if err != nil {
		return CaseView{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return CaseView{}, classifyDBError(err)
	}

	if maxOutputBytes == 0 {
		return CaseView{}, newLedgerError(ErrCodeOutputBytes)
	}
	encoded, err := marshalCanonicalWithLF(view)
	if err != nil {
		return CaseView{}, newLedgerError(ErrCodeDBFailure)
	}
	if len(encoded) > maxOutputBytes {
		return CaseView{}, newLedgerError(ErrCodeOutputBytes)
	}
	return view, nil
}

func (s *Store) ExportCase(ctx context.Context, bearer, caseID string, maxOutputBytes int) (ExportView, error) {
	if s == nil || s.conn == nil || s.conn.IsClosed() {
		return ExportView{}, newLedgerError(ErrCodeDBFailure)
	}
	actor, err := s.authenticate(bearer)
	if err != nil {
		return ExportView{}, err
	}
	if !validateIdentifier(caseID) || maxOutputBytes < 0 || maxOutputBytes > HardMaxOutputBytes {
		return ExportView{}, newLedgerError(ErrCodeInvalidInput)
	}

	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return ExportView{}, classifyDBError(err)
	}
	defer rollbackTx(s.conn, tx)

	cView, err := loadCaseViewTx(ctx, tx, caseID, actor.unitID)
	if err != nil {
		return ExportView{}, err
	}

	events, err := loadCaseEventsTx(ctx, tx, caseID)
	if err != nil {
		return ExportView{}, err
	}
	transfers, err := loadCaseTransfersTx(ctx, tx, caseID)
	if err != nil {
		return ExportView{}, err
	}
	docVersions, err := loadAllDocumentVersionsTx(ctx, tx, caseID)
	if err != nil {
		return ExportView{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return ExportView{}, classifyDBError(err)
	}

	if maxOutputBytes == 0 {
		return ExportView{}, newLedgerError(ErrCodeOutputBytes)
	}
	exp := ExportView{
		Case:             cView,
		DocumentVersions: docVersions,
		Events:           events,
		Schema:           SchemaExport,
		Transfers:        transfers,
	}
	encoded, err := marshalCanonicalWithLF(exp)
	if err != nil {
		return ExportView{}, newLedgerError(ErrCodeDBFailure)
	}
	if len(encoded) > maxOutputBytes {
		return ExportView{}, newLedgerError(ErrCodeOutputBytes)
	}
	return exp, nil
}

func (s *Store) ReadVersion(ctx context.Context, bearer, caseID, docID string, version int) (VersionContent, error) {
	if s == nil || s.conn == nil || s.conn.IsClosed() {
		return VersionContent{}, newLedgerError(ErrCodeDBFailure)
	}
	actor, err := s.authenticate(bearer)
	if err != nil {
		return VersionContent{}, err
	}
	if !validateIdentifier(caseID) || !validateIdentifier(docID) || version < 1 {
		return VersionContent{}, newLedgerError(ErrCodeInvalidInput)
	}

	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return VersionContent{}, classifyDBError(err)
	}
	defer rollbackTx(s.conn, tx)

	visible, err := isUnitParticipantTx(ctx, tx, caseID, actor.unitID)
	if err != nil {
		return VersionContent{}, err
	}
	if !visible {
		return VersionContent{}, newLedgerError(ErrCodeNotFound)
	}

	var meta DocVersionView
	var rawBytes []byte
	err = tx.QueryRow(ctx, `
		SELECT document_id, version, size, sha256, event_seq, content
		FROM document_versions
		WHERE case_id = $1 AND document_id = $2 AND version = $3
	`, caseID, docID, version).Scan(&meta.DocumentID, &meta.Version, &meta.Size, &meta.SHA256, &meta.EventSeq, &rawBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		return VersionContent{}, newLedgerError(ErrCodeNotFound)
	}
	if err != nil {
		return VersionContent{}, classifyDBError(err)
	}

	if err := tx.Commit(ctx); err != nil {
		return VersionContent{}, classifyDBError(err)
	}

	return VersionContent{
		Metadata: meta,
		Bytes:    detachBytes(rawBytes),
	}, nil
}

func loadCaseViewTx(ctx context.Context, tx pgx.Tx, caseID, actorUnit string) (CaseView, error) {
	var view CaseView
	var pendingID *string
	err := tx.QueryRow(ctx, `
		SELECT case_id, title, revision, custodian_unit, pending_transfer_id
		FROM cases WHERE case_id = $1
	`, caseID).Scan(&view.CaseID, &view.Title, &view.Revision, &view.CustodianUnit, &pendingID)
	if errors.Is(err, pgx.ErrNoRows) {
		return CaseView{}, newLedgerError(ErrCodeNotFound)
	}
	if err != nil {
		return CaseView{}, classifyDBError(err)
	}

	pRows, err := tx.Query(ctx, `SELECT unit_id FROM case_participants WHERE case_id = $1 ORDER BY unit_id COLLATE "C" ASC`, caseID)
	if err != nil {
		return CaseView{}, classifyDBError(err)
	}
	participants := make([]string, 0)
	isMember := false
	for pRows.Next() {
		var u string
		if err := pRows.Scan(&u); err != nil {
			pRows.Close()
			return CaseView{}, classifyDBError(err)
		}
		if u == actorUnit {
			isMember = true
		}
		participants = append(participants, u)
	}
	if err := pRows.Err(); err != nil {
		pRows.Close()
		return CaseView{}, classifyDBError(err)
	}
	pRows.Close()

	if !isMember {
		return CaseView{}, newLedgerError(ErrCodeNotFound)
	}

	dRows, err := tx.Query(ctx, `
		SELECT DISTINCT ON (document_id COLLATE "C") document_id, version, size, sha256, event_seq
		FROM document_versions
		WHERE case_id = $1
		ORDER BY document_id COLLATE "C" ASC, version DESC
	`, caseID)
	if err != nil {
		return CaseView{}, classifyDBError(err)
	}
	docs := make([]DocVersionView, 0)
	for dRows.Next() {
		var d DocVersionView
		if err := dRows.Scan(&d.DocumentID, &d.Version, &d.Size, &d.SHA256, &d.EventSeq); err != nil {
			dRows.Close()
			return CaseView{}, classifyDBError(err)
		}
		docs = append(docs, d)
	}
	if err := dRows.Err(); err != nil {
		dRows.Close()
		return CaseView{}, classifyDBError(err)
	}
	dRows.Close()

	if pendingID != nil {
		tv, err := loadSingleTransferViewTx(ctx, tx, caseID, *pendingID)
		if err != nil {
			return CaseView{}, err
		}
		view.PendingTransfer = &tv
	}

	view.Schema = SchemaCase
	view.Participants = participants
	view.Documents = docs
	return view, nil
}

func loadSingleTransferViewTx(ctx context.Context, tx pgx.Tx, caseID, transferID string) (TransferView, error) {
	var tv TransferView
	var kindStr string
	err := tx.QueryRow(ctx, `
		SELECT transfer_id, origin_unit, destination_unit, kind, return_of, reason, state, created_seq, terminal_seq, manifest_sha256
		FROM transfers
		WHERE case_id = $1 AND transfer_id = $2
	`, caseID, transferID).Scan(
		&tv.TransferID, &tv.OriginUnit, &tv.DestinationUnit, &kindStr,
		&tv.ReturnOf, &tv.Reason, &tv.State, &tv.CreatedSeq, &tv.TerminalSeq, &tv.ManifestSHA256,
	)
	if err != nil {
		return TransferView{}, classifyDBError(err)
	}
	tv.Kind = TransferKind(kindStr)
	manifest, err := loadManifestItemsTx(ctx, tx, caseID, transferID)
	if err != nil {
		return TransferView{}, err
	}
	tv.Manifest = manifest
	return tv, nil
}

func loadManifestItemsTx(ctx context.Context, tx pgx.Tx, caseID, transferID string) ([]DocRef, error) {
	mRows, err := tx.Query(ctx, `
		SELECT document_id, sha256, size, version
		FROM transfer_manifest_items
		WHERE case_id = $1 AND transfer_id = $2
		ORDER BY document_id COLLATE "C" ASC
	`, caseID, transferID)
	if err != nil {
		return nil, classifyDBError(err)
	}
	defer mRows.Close()

	refs := make([]DocRef, 0)
	for mRows.Next() {
		var r DocRef
		if err := mRows.Scan(&r.DocumentID, &r.SHA256, &r.Size, &r.Version); err != nil {
			return nil, classifyDBError(err)
		}
		refs = append(refs, r)
	}
	if err := mRows.Err(); err != nil {
		return nil, classifyDBError(err)
	}
	return refs, nil
}

func loadCaseEventsTx(ctx context.Context, tx pgx.Tx, caseID string) ([]EventView, error) {
	rows, err := tx.Query(ctx, `
		SELECT event_seq, revision, operation, actor_id, actor_unit, custodian_unit,
		       pending_transfer_id, transfer_id, document_id, document_version, reason
		FROM events
		WHERE case_id = $1
		ORDER BY event_seq ASC
	`, caseID)
	if err != nil {
		return nil, classifyDBError(err)
	}
	defer rows.Close()

	events := make([]EventView, 0)
	for rows.Next() {
		var ev EventView
		if err := rows.Scan(
			&ev.EventSeq, &ev.Revision, &ev.Operation, &ev.ActorID, &ev.ActorUnit, &ev.CustodianUnit,
			&ev.PendingTransferID, &ev.TransferID, &ev.DocumentID, &ev.DocumentVersion, &ev.Reason,
		); err != nil {
			return nil, classifyDBError(err)
		}
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, classifyDBError(err)
	}
	return events, nil
}

func loadCaseTransfersTx(ctx context.Context, tx pgx.Tx, caseID string) ([]TransferView, error) {
	rows, err := tx.Query(ctx, `
		SELECT transfer_id, origin_unit, destination_unit, kind, return_of, reason,
		       state, created_seq, terminal_seq, manifest_sha256
		FROM transfers
		WHERE case_id = $1
		ORDER BY created_seq ASC, transfer_id COLLATE "C" ASC
	`, caseID)
	if err != nil {
		return nil, classifyDBError(err)
	}
	transfers := make([]TransferView, 0)
	for rows.Next() {
		var tv TransferView
		var kindStr string
		if err := rows.Scan(
			&tv.TransferID, &tv.OriginUnit, &tv.DestinationUnit, &kindStr, &tv.ReturnOf, &tv.Reason,
			&tv.State, &tv.CreatedSeq, &tv.TerminalSeq, &tv.ManifestSHA256,
		); err != nil {
			rows.Close()
			return nil, classifyDBError(err)
		}
		tv.Kind = TransferKind(kindStr)
		transfers = append(transfers, tv)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, classifyDBError(err)
	}
	rows.Close()

	for i := range transfers {
		manifest, err := loadManifestItemsTx(ctx, tx, caseID, transfers[i].TransferID)
		if err != nil {
			return nil, err
		}
		transfers[i].Manifest = manifest
	}
	return transfers, nil
}

func loadAllDocumentVersionsTx(ctx context.Context, tx pgx.Tx, caseID string) ([]DocVersionView, error) {
	rows, err := tx.Query(ctx, `
		SELECT document_id, version, size, sha256, event_seq
		FROM document_versions
		WHERE case_id = $1
		ORDER BY document_id COLLATE "C" ASC, version ASC
	`, caseID)
	if err != nil {
		return nil, classifyDBError(err)
	}
	defer rows.Close()

	versions := make([]DocVersionView, 0)
	for rows.Next() {
		var dv DocVersionView
		if err := rows.Scan(&dv.DocumentID, &dv.Version, &dv.Size, &dv.SHA256, &dv.EventSeq); err != nil {
			return nil, classifyDBError(err)
		}
		versions = append(versions, dv)
	}
	if err := rows.Err(); err != nil {
		return nil, classifyDBError(err)
	}
	return versions, nil
}

func rollbackTx(conn *pgx.Conn, tx pgx.Tx) {
	if tx == nil {
		return
	}
	rbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := tx.Rollback(rbCtx)
	if err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		closeCompromisedConn(conn)
	}
}

func closeCompromisedConn(conn *pgx.Conn) {
	if conn == nil {
		return
	}
	cCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = conn.Close(cCtx)
}

func classifyReopenError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return newLedgerError(ErrCodeDBFailure)
	}
	return classifyDBError(err)
}

func classifyDBError(err error) error {
	if err == nil {
		return nil
	}
	var le *LedgerError
	if errors.As(err, &le) && le != nil {
		return le
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || pgconn.Timeout(err) {
		return newLedgerError(ErrCodeDBBusy)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "55P03", "57014", "40P01", "40001", "53300", "57P03":
			return newLedgerError(ErrCodeDBBusy)
		}
	}
	return newLedgerError(ErrCodeDBFailure)
}

func classifyCommitError(conn *pgx.Conn, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrTxCommitRollback) {
		return newLedgerError(ErrCodeDBFailure)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40001", "40P01", "55P03", "57014":
			return newLedgerError(ErrCodeDBBusy)
		}
		if strings.HasPrefix(pgErr.Code, "40") || strings.HasPrefix(pgErr.Code, "23") || strings.HasPrefix(pgErr.Code, "25") {
			return newLedgerError(ErrCodeDBFailure)
		}
	}
	closeCompromisedConn(conn)
	return newLedgerError(ErrCodeCommitUnknown)
}
