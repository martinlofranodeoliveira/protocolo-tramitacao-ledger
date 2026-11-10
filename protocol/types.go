// Codex support: missing ABI/types authored from the frozen contract after whole
// DATA review of the two complete Argon modules; not recovered model output.
package protocol

const (
	HardMaxUnits        = 8
	HardMaxCredentials  = 16
	HardMaxCases        = 16
	HardMaxEvents       = 128
	HardMaxDocuments    = 16
	HardMaxVersions     = 8
	HardMaxVersionBytes = 262144
	HardMaxCaseBytes    = 2097152
	HardMaxTotalBytes   = 16777216
	HardMaxOutputBytes  = 2097152
	HardMaxReceiptBytes = 16384
	SchemaReceipt       = "protocolo-receipt/1"
	SchemaCase          = "protocolo-case/1"
	SchemaExport        = "protocolo-export/1"
)

type Role string

const (
	RoleOperator Role = "OPERATOR"
	RoleAuditor  Role = "AUDITOR"
)

type Credential struct {
	TokenSHA256 [32]byte
	ActorID     string
	UnitID      string
	Role        Role
}
type Caps struct{ MaxCases, MaxEvents, MaxDocuments, MaxVersions, MaxVersionBytes, MaxCaseBytes, MaxTotalBytes int }

func DefaultCaps() Caps {
	return Caps{HardMaxCases, HardMaxEvents, HardMaxDocuments, HardMaxVersions, HardMaxVersionBytes, HardMaxCaseBytes, HardMaxTotalBytes}
}

type Config struct {
	Units       []string
	Credentials []Credential
	Caps        Caps
}
type TransferKind string

const (
	TransferKindForward TransferKind = "FORWARD"
	TransferKindReturn  TransferKind = "RETURN"
)

type TransferState = string

const (
	TransferStatePending   TransferState = "PENDING"
	TransferStateAccepted  TransferState = "ACCEPTED"
	TransferStateCancelled TransferState = "CANCELLED"
)

type Operation = string

const (
	OperationCreated          Operation = "CREATED"
	OperationDocumentAppended Operation = "DOCUMENT_APPENDED"
	OperationSend             Operation = "SEND"
	OperationAccept           Operation = "ACCEPT"
	OperationCancel           Operation = "CANCEL"
)

type Command interface{ protocolCommand() }
type CreateCommand struct {
	CaseID, Key      string
	ExpectedRevision int
	Title            string
	Participants     []string
}
type AppendDocumentCommand struct {
	CaseID, Key      string
	ExpectedRevision int
	DocumentID       string
	Content          []byte
}
type SendCommand struct {
	CaseID, Key                 string
	ExpectedRevision            int
	TransferID, DestinationUnit string
	Kind                        TransferKind
	ReturnOf, Reason            *string
}
type AcceptCommand struct {
	CaseID, Key      string
	ExpectedRevision int
	TransferID       string
}
type CancelCommand struct {
	CaseID, Key      string
	ExpectedRevision int
	TransferID       string
}

func (CreateCommand) protocolCommand()         {}
func (AppendDocumentCommand) protocolCommand() {}
func (SendCommand) protocolCommand()           {}
func (AcceptCommand) protocolCommand()         {}
func (CancelCommand) protocolCommand()         {}

type MutationResult struct {
	ReceiptJSON []byte
	Replayed    bool
}

// Field declaration order is canonical ASCII JSON key order. No omitempty:
// inapplicable receipt fields must be present and null.
type Receipt struct {
	ActorID           string         `json:"actor_id"`
	ActorUnit         string         `json:"actor_unit"`
	CaseID            string         `json:"case_id"`
	CustodianUnit     string         `json:"custodian_unit"`
	DocumentID        *string        `json:"document_id"`
	DocumentSHA256    *string        `json:"document_sha256"`
	DocumentSize      *int           `json:"document_size"`
	DocumentVersion   *int           `json:"document_version"`
	EventSeq          int            `json:"event_seq"`
	ManifestSHA256    *string        `json:"manifest_sha256"`
	Operation         Operation      `json:"operation"`
	PendingTransferID *string        `json:"pending_transfer_id"`
	Revision          int            `json:"revision"`
	Schema            string         `json:"schema"`
	TransferID        *string        `json:"transfer_id"`
	TransferState     *TransferState `json:"transfer_state"`
}
type DocRef struct {
	DocumentID string `json:"document_id"`
	SHA256     string `json:"sha256"`
	Size       int    `json:"size"`
	Version    int    `json:"version"`
}
type DocVersionView struct {
	DocumentID string `json:"document_id"`
	EventSeq   int    `json:"event_seq"`
	SHA256     string `json:"sha256"`
	Size       int    `json:"size"`
	Version    int    `json:"version"`
}
type TransferView struct {
	CreatedSeq      int           `json:"created_seq"`
	DestinationUnit string        `json:"destination_unit"`
	Kind            TransferKind  `json:"kind"`
	Manifest        []DocRef      `json:"manifest"`
	ManifestSHA256  string        `json:"manifest_sha256"`
	OriginUnit      string        `json:"origin_unit"`
	Reason          *string       `json:"reason"`
	ReturnOf        *string       `json:"return_of"`
	State           TransferState `json:"state"`
	TerminalSeq     *int          `json:"terminal_seq"`
	TransferID      string        `json:"transfer_id"`
}
type CaseView struct {
	CaseID          string           `json:"case_id"`
	CustodianUnit   string           `json:"custodian_unit"`
	Documents       []DocVersionView `json:"documents"`
	Participants    []string         `json:"participants"`
	PendingTransfer *TransferView    `json:"pending_transfer"`
	Revision        int              `json:"revision"`
	Schema          string           `json:"schema"`
	Title           string           `json:"title"`
}
type EventView struct {
	ActorID           string    `json:"actor_id"`
	ActorUnit         string    `json:"actor_unit"`
	CustodianUnit     string    `json:"custodian_unit"`
	DocumentID        *string   `json:"document_id"`
	DocumentVersion   *int      `json:"document_version"`
	EventSeq          int       `json:"event_seq"`
	Operation         Operation `json:"operation"`
	PendingTransferID *string   `json:"pending_transfer_id"`
	Reason            *string   `json:"reason"`
	Revision          int       `json:"revision"`
	TransferID        *string   `json:"transfer_id"`
}
type ExportView struct {
	Case             CaseView         `json:"case"`
	DocumentVersions []DocVersionView `json:"document_versions"`
	Events           []EventView      `json:"events"`
	Schema           string           `json:"schema"`
	Transfers        []TransferView   `json:"transfers"`
}
type VersionContent struct {
	Metadata DocVersionView
	Bytes    []byte `json:"-"`
}

// Error strings contain only a closed reason code, never driver error text.
type LedgerError struct {
	Code       string
	HTTPStatus int
}

func (e *LedgerError) Error() string { return e.Code }

const (
	ErrCodeInvalidInput         = "INVALID_INPUT"
	ErrCodeSchema               = "SCHEMA"
	ErrCodeUnauthenticated      = "UNAUTHENTICATED"
	ErrCodeNotFound             = "NOT_FOUND"
	ErrCodeReadOnly             = "READ_ONLY"
	ErrCodeCustodyAuthority     = "CUSTODY_AUTHORITY"
	ErrCodeDestinationAuthority = "DESTINATION_AUTHORITY"
	ErrCodeStaleRevision        = "STALE_REVISION"
	ErrCodeKeyConflict          = "KEY_CONFLICT"
	ErrCodePendingExists        = "PENDING_EXISTS"
	ErrCodeTransferTerminal     = "TRANSFER_TERMINAL"
	ErrCodeDocumentPending      = "DOCUMENT_PENDING"
	ErrCodeReturnLineage        = "RETURN_LINEAGE"
	ErrCodeCaseBudget           = "CASE_BUDGET"
	ErrCodeEventBudget          = "EVENT_BUDGET"
	ErrCodeDocumentBudget       = "DOCUMENT_BUDGET"
	ErrCodeVersionBudget        = "VERSION_BUDGET"
	ErrCodeByteBudget           = "BYTE_BUDGET"
	ErrCodeOutputBytes          = "OUTPUT_BYTES"
	ErrCodeInputBytes           = "INPUT_BYTES"
	ErrCodeDBBusy               = "DB_BUSY"
	ErrCodeDBFailure            = "DB_FAILURE"
	ErrCodeCommitUnknown        = "COMMIT_UNKNOWN"
)

func newLedgerError(code string) *LedgerError {
	status := 503
	switch code {
	case ErrCodeInvalidInput, ErrCodeSchema:
		status = 400
	case ErrCodeUnauthenticated:
		status = 401
	case ErrCodeNotFound:
		status = 404
	case ErrCodeReadOnly, ErrCodeCustodyAuthority, ErrCodeDestinationAuthority:
		status = 403
	case ErrCodeStaleRevision, ErrCodeKeyConflict, ErrCodePendingExists, ErrCodeTransferTerminal, ErrCodeDocumentPending, ErrCodeReturnLineage:
		status = 409
	case ErrCodeCaseBudget, ErrCodeEventBudget, ErrCodeDocumentBudget, ErrCodeVersionBudget, ErrCodeByteBudget, ErrCodeOutputBytes:
		status = 422
	case ErrCodeInputBytes:
		status = 413
	case ErrCodeDBBusy, ErrCodeDBFailure, ErrCodeCommitUnknown:
	default:
		code = ErrCodeDBFailure
	}
	return &LedgerError{Code: code, HTTPStatus: status}
}
