package protocol

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

func (s *Store) Execute(ctx context.Context, bearer string, cmd Command) (MutationResult, error) {
	if s == nil || s.conn == nil || s.conn.IsClosed() {
		return MutationResult{}, newLedgerError(ErrCodeDBFailure)
	}
	actor, err := s.authenticate(bearer)
	if err != nil {
		return MutationResult{}, err
	}
	if cmd == nil {
		return MutationResult{}, newLedgerError(ErrCodeSchema)
	}

	switch c := cmd.(type) {
	case CreateCommand:
		return s.execCreate(ctx, actor, c)
	case AppendDocumentCommand:
		return s.execAppendDocument(ctx, actor, c)
	case SendCommand:
		return s.execSend(ctx, actor, c)
	case AcceptCommand:
		return s.execAcceptOrCancel(ctx, actor, c.CaseID, c.Key, c.ExpectedRevision, c.TransferID, true)
	case CancelCommand:
		return s.execAcceptOrCancel(ctx, actor, c.CaseID, c.Key, c.ExpectedRevision, c.TransferID, false)
	default:
		return MutationResult{}, newLedgerError(ErrCodeSchema)
	}
}

func (s *Store) execCreate(ctx context.Context, actor actorPrincipal, cmd CreateCommand) (MutationResult, error) {
	if !validateIdentifier(cmd.CaseID) || !validateKey(cmd.Key) || !validateRevisionRange(cmd.ExpectedRevision) || !validateTitleOrReason(cmd.Title) {
		return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
	}
	sortedParticipants, err := s.validateParticipantsList(cmd.Participants)
	if err != nil {
		return MutationResult{}, err
	}
	fp := fingerprintCreate(cmd)

	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}
	committed := false
	defer func() {
		if !committed {
			rollbackTx(s.conn, tx)
		}
	}()

	var globalCases int
	var globalBytes int64
	if err := tx.QueryRow(ctx, `SELECT case_count, total_bytes FROM global_state WHERE id = 1 FOR UPDATE`).Scan(&globalCases, &globalBytes); err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	var existingRev int
	err = tx.QueryRow(ctx, `SELECT revision FROM cases WHERE case_id = $1 FOR UPDATE`, cmd.CaseID).Scan(&existingRev)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return MutationResult{}, classifyDBError(err)
	}

	if err == nil {
		visible, verr := isUnitParticipantTx(ctx, tx, cmd.CaseID, actor.unitID)
		if verr != nil {
			return MutationResult{}, verr
		}
		if !visible {
			return MutationResult{}, newLedgerError(ErrCodeNotFound)
		}
		if actor.role == RoleAuditor {
			return MutationResult{}, newLedgerError(ErrCodeReadOnly)
		}
		replayed, rerr := checkIdempotencyTx(ctx, tx, cmd.CaseID, actor.actorID, cmd.Key, fp)
		if rerr != nil {
			return MutationResult{}, rerr
		}
		if replayed != nil {
			return MutationResult{ReceiptJSON: replayed, Replayed: true}, nil
		}
		if !slices.Contains(sortedParticipants, actor.unitID) {
			return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
		}
		return MutationResult{}, newLedgerError(ErrCodeStaleRevision)
	}

	if !slices.Contains(sortedParticipants, actor.unitID) {
		return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
	}
	if actor.role == RoleAuditor {
		return MutationResult{}, newLedgerError(ErrCodeReadOnly)
	}
	if cmd.ExpectedRevision != 0 {
		return MutationResult{}, newLedgerError(ErrCodeStaleRevision)
	}
	if globalCases+1 > s.cfg.caps.MaxCases {
		return MutationResult{}, newLedgerError(ErrCodeCaseBudget)
	}
	if 1 > s.cfg.caps.MaxEvents {
		return MutationResult{}, newLedgerError(ErrCodeEventBudget)
	}

	const newRev = 1
	_, err = tx.Exec(ctx,
		`INSERT INTO cases (case_id, title, revision, custodian_unit, pending_transfer_id, doc_count, byte_size)
		 VALUES ($1, $2, $3, $4, NULL, 0, 0)`,
		cmd.CaseID, cmd.Title, newRev, actor.unitID,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	for _, u := range sortedParticipants {
		if _, err := tx.Exec(ctx, `INSERT INTO case_participants (case_id, unit_id) VALUES ($1, $2)`, cmd.CaseID, u); err != nil {
			return MutationResult{}, classifyDBError(err)
		}
	}

	if _, err := tx.Exec(ctx, `UPDATE global_state SET case_count = case_count + 1 WHERE id = 1`); err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO events (case_id, event_seq, revision, operation, actor_id, actor_unit, custodian_unit, pending_transfer_id, transfer_id, document_id, document_version, reason)
		 VALUES ($1, $2, $2, $3, $4, $5, $6, NULL, NULL, NULL, NULL, NULL)`,
		cmd.CaseID, newRev, OperationCreated, actor.actorID, actor.unitID, actor.unitID,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	receiptBytes, err := buildReceiptBytes(Receipt{
		ActorID:       actor.actorID,
		ActorUnit:     actor.unitID,
		CaseID:        cmd.CaseID,
		CustodianUnit: actor.unitID,
		EventSeq:      newRev,
		Operation:     OperationCreated,
		Revision:      newRev,
		Schema:        SchemaReceipt,
	})
	if err != nil {
		return MutationResult{}, err
	}

	if err := insertReceiptTx(ctx, tx, cmd.CaseID, actor.actorID, cmd.Key, fp, receiptBytes); err != nil {
		return MutationResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return MutationResult{}, classifyCommitError(s.conn, err)
	}
	committed = true
	return MutationResult{ReceiptJSON: detachBytes(receiptBytes), Replayed: false}, nil
}

func (s *Store) execAppendDocument(ctx context.Context, actor actorPrincipal, cmd AppendDocumentCommand) (MutationResult, error) {
	if len(cmd.Content) > HardMaxVersionBytes {
		return MutationResult{}, newLedgerError(ErrCodeInputBytes)
	}
	contentCopy := make([]byte, len(cmd.Content))
	copy(contentCopy, cmd.Content)

	if !validateIdentifier(cmd.CaseID) || !validateKey(cmd.Key) || !validateRevisionRange(cmd.ExpectedRevision) || !validateIdentifier(cmd.DocumentID) {
		return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
	}

	docSum := sha256.Sum256(contentCopy)
	docHex := hex.EncodeToString(docSum[:])
	docSize := len(contentCopy)
	fp := fingerprintAppendDocument(cmd.CaseID, cmd.Key, cmd.ExpectedRevision, cmd.DocumentID, docSize, docSum)

	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}
	committed := false
	defer func() {
		if !committed {
			rollbackTx(s.conn, tx)
		}
	}()

	var globalCases int
	var globalBytes int64
	if err := tx.QueryRow(ctx, `SELECT case_count, total_bytes FROM global_state WHERE id = 1 FOR UPDATE`).Scan(&globalCases, &globalBytes); err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	cRow, err := lockCaseAndCheckVisibilityTx(ctx, tx, cmd.CaseID, actor.unitID)
	if err != nil {
		return MutationResult{}, err
	}
	if actor.role == RoleAuditor {
		return MutationResult{}, newLedgerError(ErrCodeReadOnly)
	}

	replayed, err := checkIdempotencyTx(ctx, tx, cmd.CaseID, actor.actorID, cmd.Key, fp)
	if err != nil {
		return MutationResult{}, err
	}
	if replayed != nil {
		return MutationResult{ReceiptJSON: replayed, Replayed: true}, nil
	}

	if cmd.ExpectedRevision != cRow.revision {
		return MutationResult{}, newLedgerError(ErrCodeStaleRevision)
	}
	if cRow.custodianUnit != actor.unitID {
		return MutationResult{}, newLedgerError(ErrCodeCustodyAuthority)
	}
	if cRow.pendingTransferID != nil {
		return MutationResult{}, newLedgerError(ErrCodeDocumentPending)
	}
	if cRow.revision+1 > s.cfg.caps.MaxEvents {
		return MutationResult{}, newLedgerError(ErrCodeEventBudget)
	}

	var curVersion int
	err = tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(version), 0) FROM document_versions WHERE case_id = $1 AND document_id = $2`,
		cmd.CaseID, cmd.DocumentID,
	).Scan(&curVersion)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	newDocCount := cRow.docCount
	if curVersion == 0 {
		if cRow.docCount+1 > s.cfg.caps.MaxDocuments {
			return MutationResult{}, newLedgerError(ErrCodeDocumentBudget)
		}
		newDocCount++
	}
	newVersion := curVersion + 1
	if newVersion > s.cfg.caps.MaxVersions {
		return MutationResult{}, newLedgerError(ErrCodeVersionBudget)
	}
	if docSize > s.cfg.caps.MaxVersionBytes {
		return MutationResult{}, newLedgerError(ErrCodeByteBudget)
	}
	if cRow.byteSize+int64(docSize) > int64(s.cfg.caps.MaxCaseBytes) {
		return MutationResult{}, newLedgerError(ErrCodeByteBudget)
	}
	if globalBytes+int64(docSize) > int64(s.cfg.caps.MaxTotalBytes) {
		return MutationResult{}, newLedgerError(ErrCodeByteBudget)
	}

	newRev := cRow.revision + 1
	_, err = tx.Exec(ctx,
		`INSERT INTO document_versions (case_id, document_id, version, size, sha256, event_seq, content)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		cmd.CaseID, cmd.DocumentID, newVersion, docSize, docHex, newRev, contentCopy,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	_, err = tx.Exec(ctx,
		`UPDATE cases SET revision = $2, doc_count = $3, byte_size = byte_size + $4 WHERE case_id = $1`,
		cmd.CaseID, newRev, newDocCount, int64(docSize),
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	if _, err := tx.Exec(ctx, `UPDATE global_state SET total_bytes = total_bytes + $1 WHERE id = 1`, int64(docSize)); err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO events (case_id, event_seq, revision, operation, actor_id, actor_unit, custodian_unit, pending_transfer_id, transfer_id, document_id, document_version, reason)
		 VALUES ($1, $2, $2, $3, $4, $5, $6, NULL, NULL, $7, $8, NULL)`,
		cmd.CaseID, newRev, OperationDocumentAppended, actor.actorID, actor.unitID, cRow.custodianUnit, cmd.DocumentID, newVersion,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	docIDCopy := cmd.DocumentID
	receiptBytes, err := buildReceiptBytes(Receipt{
		ActorID:         actor.actorID,
		ActorUnit:       actor.unitID,
		CaseID:          cmd.CaseID,
		CustodianUnit:   cRow.custodianUnit,
		DocumentID:      &docIDCopy,
		DocumentSHA256:  &docHex,
		DocumentSize:    &docSize,
		DocumentVersion: &newVersion,
		EventSeq:        newRev,
		Operation:       OperationDocumentAppended,
		Revision:        newRev,
		Schema:          SchemaReceipt,
	})
	if err != nil {
		return MutationResult{}, err
	}

	if err := insertReceiptTx(ctx, tx, cmd.CaseID, actor.actorID, cmd.Key, fp, receiptBytes); err != nil {
		return MutationResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return MutationResult{}, classifyCommitError(s.conn, err)
	}
	committed = true
	return MutationResult{ReceiptJSON: detachBytes(receiptBytes), Replayed: false}, nil
}

func (s *Store) execSend(ctx context.Context, actor actorPrincipal, cmd SendCommand) (MutationResult, error) {
	if !validateIdentifier(cmd.CaseID) || !validateKey(cmd.Key) || !validateRevisionRange(cmd.ExpectedRevision) ||
		!validateIdentifier(cmd.TransferID) || !validateIdentifier(cmd.DestinationUnit) || !s.cfg.unitSet[cmd.DestinationUnit] {
		return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
	}
	var returnOfVal *string
	var reasonVal *string
	switch cmd.Kind {
	case TransferKindForward:
		if cmd.ReturnOf != nil || cmd.Reason != nil {
			return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
		}
	case TransferKindReturn:
		if cmd.ReturnOf == nil || cmd.Reason == nil {
			return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
		}
		if !validateIdentifier(*cmd.ReturnOf) || !validateTitleOrReason(*cmd.Reason) {
			return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
		}
		ro := *cmd.ReturnOf
		rs := *cmd.Reason
		returnOfVal = &ro
		reasonVal = &rs
	default:
		return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
	}

	fp := fingerprintSend(cmd)

	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}
	committed := false
	defer func() {
		if !committed {
			rollbackTx(s.conn, tx)
		}
	}()

	var globalCases int
	var globalBytes int64
	if err := tx.QueryRow(ctx, `SELECT case_count, total_bytes FROM global_state WHERE id = 1 FOR UPDATE`).Scan(&globalCases, &globalBytes); err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	cRow, err := lockCaseAndCheckVisibilityTx(ctx, tx, cmd.CaseID, actor.unitID)
	if err != nil {
		return MutationResult{}, err
	}
	if actor.role == RoleAuditor {
		return MutationResult{}, newLedgerError(ErrCodeReadOnly)
	}

	replayed, err := checkIdempotencyTx(ctx, tx, cmd.CaseID, actor.actorID, cmd.Key, fp)
	if err != nil {
		return MutationResult{}, err
	}
	if replayed != nil {
		return MutationResult{ReceiptJSON: replayed, Replayed: true}, nil
	}

	if cmd.ExpectedRevision != cRow.revision {
		return MutationResult{}, newLedgerError(ErrCodeStaleRevision)
	}
	if cRow.custodianUnit != actor.unitID {
		return MutationResult{}, newLedgerError(ErrCodeCustodyAuthority)
	}
	if cRow.pendingTransferID != nil {
		return MutationResult{}, newLedgerError(ErrCodePendingExists)
	}
	if cmd.DestinationUnit == cRow.custodianUnit {
		return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
	}
	destParticipant, err := isUnitParticipantTx(ctx, tx, cmd.CaseID, cmd.DestinationUnit)
	if err != nil {
		return MutationResult{}, err
	}
	if !destParticipant {
		return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
	}

	var existingTransferState string
	err = tx.QueryRow(ctx, `SELECT state FROM transfers WHERE case_id = $1 AND transfer_id = $2`, cmd.CaseID, cmd.TransferID).Scan(&existingTransferState)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return MutationResult{}, classifyDBError(err)
	}
	if err == nil {
		return MutationResult{}, newLedgerError(ErrCodeTransferTerminal)
	}

	if cmd.Kind == TransferKindReturn {
		var refOrigin, refDest, refState string
		err := tx.QueryRow(ctx,
			`SELECT origin_unit, destination_unit, state FROM transfers WHERE case_id = $1 AND transfer_id = $2`,
			cmd.CaseID, *returnOfVal,
		).Scan(&refOrigin, &refDest, &refState)
		if errors.Is(err, pgx.ErrNoRows) {
			return MutationResult{}, newLedgerError(ErrCodeReturnLineage)
		}
		if err != nil {
			return MutationResult{}, classifyDBError(err)
		}
		if refState != TransferStateAccepted || refDest != cRow.custodianUnit || refOrigin != cmd.DestinationUnit {
			return MutationResult{}, newLedgerError(ErrCodeReturnLineage)
		}
	}

	if cRow.revision+2 > s.cfg.caps.MaxEvents {
		return MutationResult{}, newLedgerError(ErrCodeEventBudget)
	}

	manifestRefs, manifestHex, err := computeCurrentManifestTx(ctx, tx, cmd.CaseID)
	if err != nil {
		return MutationResult{}, err
	}

	newRev := cRow.revision + 1
	_, err = tx.Exec(ctx,
		`INSERT INTO transfers (case_id, transfer_id, origin_unit, destination_unit, kind, return_of, reason, state, created_seq, terminal_seq, manifest_sha256)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NULL, $10)`,
		cmd.CaseID, cmd.TransferID, cRow.custodianUnit, cmd.DestinationUnit, cmd.Kind, returnOfVal, reasonVal, TransferStatePending, newRev, manifestHex,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	for _, ref := range manifestRefs {
		_, err := tx.Exec(ctx,
			`INSERT INTO transfer_manifest_items (case_id, transfer_id, document_id, version, size, sha256)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			cmd.CaseID, cmd.TransferID, ref.DocumentID, ref.Version, ref.Size, ref.SHA256,
		)
		if err != nil {
			return MutationResult{}, classifyDBError(err)
		}
	}

	_, err = tx.Exec(ctx,
		`UPDATE cases SET revision = $2, pending_transfer_id = $3 WHERE case_id = $1`,
		cmd.CaseID, newRev, cmd.TransferID,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO events (case_id, event_seq, revision, operation, actor_id, actor_unit, custodian_unit, pending_transfer_id, transfer_id, document_id, document_version, reason)
		 VALUES ($1, $2, $2, $3, $4, $5, $6, $7, $7, NULL, NULL, $8)`,
		cmd.CaseID, newRev, OperationSend, actor.actorID, actor.unitID, cRow.custodianUnit, cmd.TransferID, reasonVal,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	tidCopy := cmd.TransferID
	statePending := TransferStatePending
	receiptBytes, err := buildReceiptBytes(Receipt{
		ActorID:           actor.actorID,
		ActorUnit:         actor.unitID,
		CaseID:            cmd.CaseID,
		CustodianUnit:     cRow.custodianUnit,
		EventSeq:          newRev,
		ManifestSHA256:    &manifestHex,
		Operation:         OperationSend,
		PendingTransferID: &tidCopy,
		Revision:          newRev,
		Schema:            SchemaReceipt,
		TransferID:        &tidCopy,
		TransferState:     &statePending,
	})
	if err != nil {
		return MutationResult{}, err
	}

	if err := insertReceiptTx(ctx, tx, cmd.CaseID, actor.actorID, cmd.Key, fp, receiptBytes); err != nil {
		return MutationResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return MutationResult{}, classifyCommitError(s.conn, err)
	}
	committed = true
	return MutationResult{ReceiptJSON: detachBytes(receiptBytes), Replayed: false}, nil
}

func (s *Store) execAcceptOrCancel(ctx context.Context, actor actorPrincipal, caseID, key string, expectedRev int, transferID string, isAccept bool) (MutationResult, error) {
	if !validateIdentifier(caseID) || !validateKey(key) || !validateRevisionRange(expectedRev) || !validateIdentifier(transferID) {
		return MutationResult{}, newLedgerError(ErrCodeInvalidInput)
	}
	opName := OperationCancel
	if isAccept {
		opName = OperationAccept
	}
	fp := fingerprintAcceptOrCancel(opName, caseID, key, expectedRev, transferID)

	tx, err := s.conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}
	committed := false
	defer func() {
		if !committed {
			rollbackTx(s.conn, tx)
		}
	}()

	var globalCases int
	var globalBytes int64
	if err := tx.QueryRow(ctx, `SELECT case_count, total_bytes FROM global_state WHERE id = 1 FOR UPDATE`).Scan(&globalCases, &globalBytes); err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	cRow, err := lockCaseAndCheckVisibilityTx(ctx, tx, caseID, actor.unitID)
	if err != nil {
		return MutationResult{}, err
	}
	if actor.role == RoleAuditor {
		return MutationResult{}, newLedgerError(ErrCodeReadOnly)
	}

	replayed, err := checkIdempotencyTx(ctx, tx, caseID, actor.actorID, key, fp)
	if err != nil {
		return MutationResult{}, err
	}
	if replayed != nil {
		return MutationResult{ReceiptJSON: replayed, Replayed: true}, nil
	}

	if expectedRev != cRow.revision {
		return MutationResult{}, newLedgerError(ErrCodeStaleRevision)
	}

	var originUnit, destUnit, tState, manifestHex string
	err = tx.QueryRow(ctx,
		`SELECT origin_unit, destination_unit, state, manifest_sha256 FROM transfers WHERE case_id = $1 AND transfer_id = $2 FOR UPDATE`,
		caseID, transferID,
	).Scan(&originUnit, &destUnit, &tState, &manifestHex)
	if errors.Is(err, pgx.ErrNoRows) {
		return MutationResult{}, newLedgerError(ErrCodeNotFound)
	}
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	if isAccept {
		if destUnit != actor.unitID {
			return MutationResult{}, newLedgerError(ErrCodeDestinationAuthority)
		}
	} else {
		if originUnit != actor.unitID {
			return MutationResult{}, newLedgerError(ErrCodeCustodyAuthority)
		}
	}

	if tState != TransferStatePending || cRow.pendingTransferID == nil || *cRow.pendingTransferID != transferID {
		return MutationResult{}, newLedgerError(ErrCodeTransferTerminal)
	}
	if !isAccept && cRow.custodianUnit != actor.unitID {
		return MutationResult{}, newLedgerError(ErrCodeCustodyAuthority)
	}
	if cRow.revision+1 > s.cfg.caps.MaxEvents {
		return MutationResult{}, newLedgerError(ErrCodeEventBudget)
	}

	newRev := cRow.revision + 1
	newState := TransferStateCancelled
	newCustodian := cRow.custodianUnit
	if isAccept {
		newState = TransferStateAccepted
		newCustodian = destUnit
	}

	tag, err := tx.Exec(ctx,
		`UPDATE transfers SET state = $3, terminal_seq = $4 WHERE case_id = $1 AND transfer_id = $2 AND state = 'PENDING'`,
		caseID, transferID, newState, newRev,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}
	if tag.RowsAffected() != 1 {
		return MutationResult{}, newLedgerError(ErrCodeTransferTerminal)
	}

	_, err = tx.Exec(ctx,
		`UPDATE cases SET revision = $2, custodian_unit = $3, pending_transfer_id = NULL WHERE case_id = $1`,
		caseID, newRev, newCustodian,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO events (case_id, event_seq, revision, operation, actor_id, actor_unit, custodian_unit, pending_transfer_id, transfer_id, document_id, document_version, reason)
		 VALUES ($1, $2, $2, $3, $4, $5, $6, NULL, $7, NULL, NULL, NULL)`,
		caseID, newRev, opName, actor.actorID, actor.unitID, newCustodian, transferID,
	)
	if err != nil {
		return MutationResult{}, classifyDBError(err)
	}

	tidCopy := transferID
	receiptBytes, err := buildReceiptBytes(Receipt{
		ActorID:        actor.actorID,
		ActorUnit:      actor.unitID,
		CaseID:         caseID,
		CustodianUnit:  newCustodian,
		EventSeq:       newRev,
		ManifestSHA256: &manifestHex,
		Operation:      opName,
		Revision:       newRev,
		Schema:         SchemaReceipt,
		TransferID:     &tidCopy,
		TransferState:  &newState,
	})
	if err != nil {
		return MutationResult{}, err
	}

	if err := insertReceiptTx(ctx, tx, caseID, actor.actorID, key, fp, receiptBytes); err != nil {
		return MutationResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return MutationResult{}, classifyCommitError(s.conn, err)
	}
	committed = true
	return MutationResult{ReceiptJSON: detachBytes(receiptBytes), Replayed: false}, nil
}

type lockedCaseRow struct {
	revision          int
	custodianUnit     string
	pendingTransferID *string
	docCount          int
	byteSize          int64
}

func lockCaseAndCheckVisibilityTx(ctx context.Context, tx pgx.Tx, caseID, unitID string) (lockedCaseRow, error) {
	var row lockedCaseRow
	err := tx.QueryRow(ctx,
		`SELECT revision, custodian_unit, pending_transfer_id, doc_count, byte_size FROM cases WHERE case_id = $1 FOR UPDATE`,
		caseID,
	).Scan(&row.revision, &row.custodianUnit, &row.pendingTransferID, &row.docCount, &row.byteSize)
	if errors.Is(err, pgx.ErrNoRows) {
		return lockedCaseRow{}, newLedgerError(ErrCodeNotFound)
	}
	if err != nil {
		return lockedCaseRow{}, classifyDBError(err)
	}
	visible, err := isUnitParticipantTx(ctx, tx, caseID, unitID)
	if err != nil {
		return lockedCaseRow{}, err
	}
	if !visible {
		return lockedCaseRow{}, newLedgerError(ErrCodeNotFound)
	}
	return row, nil
}

func isUnitParticipantTx(ctx context.Context, tx pgx.Tx, caseID, unitID string) (bool, error) {
	var exists bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM case_participants WHERE case_id = $1 AND unit_id = $2)`,
		caseID, unitID,
	).Scan(&exists)
	if err != nil {
		return false, classifyDBError(err)
	}
	return exists, nil
}

func checkIdempotencyTx(ctx context.Context, tx pgx.Tx, caseID, actorID, key string, fp []byte) ([]byte, error) {
	var savedFP, savedReceipt []byte
	err := tx.QueryRow(ctx,
		`SELECT fingerprint, receipt_json FROM receipts WHERE case_id = $1 AND actor_id = $2 AND idempotency_key = $3`,
		caseID, actorID, key,
	).Scan(&savedFP, &savedReceipt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, classifyDBError(err)
	}
	if !bytes.Equal(savedFP, fp) {
		return nil, newLedgerError(ErrCodeKeyConflict)
	}
	return detachBytes(savedReceipt), nil
}

func insertReceiptTx(ctx context.Context, tx pgx.Tx, caseID, actorID, key string, fp, receiptBytes []byte) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO receipts (case_id, actor_id, idempotency_key, fingerprint, receipt_json)
		 VALUES ($1, $2, $3, $4, $5)`,
		caseID, actorID, key, fp, receiptBytes,
	)
	if err != nil {
		return classifyDBError(err)
	}
	return nil
}

func computeCurrentManifestTx(ctx context.Context, tx pgx.Tx, caseID string) ([]DocRef, string, error) {
	rows, err := tx.Query(ctx,
		`SELECT DISTINCT ON (document_id COLLATE "C") document_id, sha256, size, version
		 FROM document_versions
		 WHERE case_id = $1
		 ORDER BY document_id COLLATE "C" ASC, version DESC`,
		caseID,
	)
	if err != nil {
		return nil, "", classifyDBError(err)
	}
	defer rows.Close()

	refs := make([]DocRef, 0)
	for rows.Next() {
		var r DocRef
		if err := rows.Scan(&r.DocumentID, &r.SHA256, &r.Size, &r.Version); err != nil {
			return nil, "", classifyDBError(err)
		}
		refs = append(refs, r)
	}
	if err := rows.Err(); err != nil {
		return nil, "", classifyDBError(err)
	}

	manifestBytes, err := marshalCanonicalWithLF(refs)
	if err != nil {
		return nil, "", newLedgerError(ErrCodeDBFailure)
	}
	sum := sha256.Sum256(manifestBytes)
	return refs, hex.EncodeToString(sum[:]), nil
}

func buildReceiptBytes(r Receipt) ([]byte, error) {
	b, err := marshalCanonicalWithLF(r)
	if err != nil || len(b) > HardMaxReceiptBytes {
		return nil, newLedgerError(ErrCodeDBFailure)
	}
	return b, nil
}

func marshalCanonicalWithLF(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	b = append(b, '\n')
	return b, nil
}

func validateIdentifier(s string) bool {
	if len(s) < 1 || len(s) > 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'
		if i == 0 {
			if !isAlphaNum {
				return false
			}
		} else {
			if !isAlphaNum && c != '-' {
				return false
			}
		}
	}
	return true
}

func validateKey(s string) bool {
	if len(s) < 1 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func validateRevisionRange(rev int) bool {
	return rev >= 0 && rev <= HardMaxEvents
}

func validateTitleOrReason(s string) bool {
	if len(s) < 1 || len(s) > 512 || !utf8.ValidString(s) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == 0x7F {
			return false
		}
	}
	return strings.TrimSpace(s) != ""
}

func (s *Store) validateParticipantsList(participants []string) ([]string, error) {
	if len(participants) < 2 || len(participants) > HardMaxUnits {
		return nil, newLedgerError(ErrCodeInvalidInput)
	}
	seen := make(map[string]bool, len(participants))
	out := make([]string, len(participants))
	for i, u := range participants {
		if !validateIdentifier(u) || !s.cfg.unitSet[u] || seen[u] {
			return nil, newLedgerError(ErrCodeInvalidInput)
		}
		seen[u] = true
		out[i] = u
	}
	slices.Sort(out)
	return out, nil
}

func fingerprintCreate(cmd CreateCommand) []byte {
	var buf bytes.Buffer
	fpWriteString(&buf, "CREATE")
	fpWriteString(&buf, cmd.CaseID)
	fpWriteString(&buf, cmd.Key)
	fpWriteInt(&buf, cmd.ExpectedRevision)
	fpWriteString(&buf, cmd.Title)
	fpWriteInt(&buf, len(cmd.Participants))
	for _, p := range cmd.Participants {
		fpWriteString(&buf, p)
	}
	return buf.Bytes()
}

func fingerprintAppendDocument(caseID, key string, expectedRev int, docID string, size int, sum [32]byte) []byte {
	var buf bytes.Buffer
	fpWriteString(&buf, "APPEND_DOCUMENT")
	fpWriteString(&buf, caseID)
	fpWriteString(&buf, key)
	fpWriteInt(&buf, expectedRev)
	fpWriteString(&buf, docID)
	fpWriteInt(&buf, size)
	buf.Write(sum[:])
	return buf.Bytes()
}

func fingerprintSend(cmd SendCommand) []byte {
	var buf bytes.Buffer
	fpWriteString(&buf, "SEND")
	fpWriteString(&buf, cmd.CaseID)
	fpWriteString(&buf, cmd.Key)
	fpWriteInt(&buf, cmd.ExpectedRevision)
	fpWriteString(&buf, cmd.TransferID)
	fpWriteString(&buf, cmd.DestinationUnit)
	fpWriteString(&buf, string(cmd.Kind))
	fpWriteOptString(&buf, cmd.ReturnOf)
	fpWriteOptString(&buf, cmd.Reason)
	return buf.Bytes()
}

func fingerprintAcceptOrCancel(op, caseID, key string, expectedRev int, transferID string) []byte {
	var buf bytes.Buffer
	fpWriteString(&buf, op)
	fpWriteString(&buf, caseID)
	fpWriteString(&buf, key)
	fpWriteInt(&buf, expectedRev)
	fpWriteString(&buf, transferID)
	return buf.Bytes()
}

func fpWriteInt(buf *bytes.Buffer, v int) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(v))
	buf.Write(b[:])
}

func fpWriteString(buf *bytes.Buffer, s string) {
	fpWriteInt(buf, len(s))
	buf.WriteString(s)
}

func fpWriteOptString(buf *bytes.Buffer, s *string) {
	if s == nil {
		buf.WriteByte(0)
		return
	}
	buf.WriteByte(1)
	fpWriteString(buf, *s)
}

func detachBytes(in []byte) []byte {
	out := make([]byte, len(in))
	copy(out, in)
	return out
}
