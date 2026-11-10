# SDK: fixed lab API

This package is for a caller-owned, fresh, isolated PostgreSQL 17 lab. Bootstrap
creates the cluster-global `protocol_runtime` role, revokes PUBLIC CREATE on the
public schema and TEMPORARY on its database, and creates `protocol_v1`.
Never call it against a shared/existing database. The public demo has no DSN or
configuration option and creates only its own temporary cluster.

```go
InitializeNew(ctx context.Context, admin *pgx.Conn, cfg Config) error
NewStore(ctx context.Context, conn *pgx.Conn, cfg Config) (*Store, error)
(*Store).Execute(ctx context.Context, bearer string, cmd Command) (MutationResult, error)
(*Store).GetCase(ctx context.Context, bearer, caseID string, maxOutputBytes int) (CaseView, error)
(*Store).ExportCase(ctx context.Context, bearer, caseID string, maxOutputBytes int) (ExportView, error)
(*Store).ReadVersion(ctx context.Context, bearer, caseID, docID string, version int) (VersionContent, error)
```

Initializers require an idle, non-busy connection. An existing caller-owned
transaction is refused with DB_BUSY before SQL; it is never committed implicitly.

One Store borrows one healthy `*pgx.Conn`, exclusively and sequentially; the
caller owns/closes it. Concurrent clients use distinct Stores/connections.
Configuration is detached, fixed and compared on reopen; there is no migration.
It contains known units, fixed credentials and explicit `Caps`. `DefaultCaps()`
returns hard caps; the all-zero struct means all admission caps are zero.

A credential stores only `TokenSHA256 [32]byte`, `ActorID`, `UnitID` and `Role`.
Actor IDs and token digests are unique. The client bearer is exactly 64 lowerhex
ASCII characters representing 32 random bytes. The digest is SHA-256 of those
64 ASCII bytes, not of the decoded bytes. Roles are OPERATOR and AUDITOR.
No raw bearer enters persisted configuration, command fingerprint or receipt.

`Command` is a closed union of five value structs: `CreateCommand`,
`AppendDocumentCommand`, `SendCommand`, `AcceptCommand`, `CancelCommand`.
Pointers and custom command types are rejected. IDs use
`[A-Za-z0-9_][A-Za-z0-9_-]{0,31}`; keys use 1..64 ASCII letters/digits/underscore/hyphen.
Titles and required reasons are nonblank valid UTF-8, 1..512 bytes, without ASCII
controls. Transfer kinds are FORWARD and RETURN; only RETURN supplies reason and
return reference. There is no actor/unit/role field in a command.

`MutationResult.ReceiptJSON` is the complete original canonical JSON plus LF;
`Replayed` is separate SDK metadata. A successful retry keeps the original bytes,
including null fields, without attaching current state. Retry scope is
(actor,case,key); changed content returns KEY_CONFLICT before stale revision.

Get and Export return closed detached DTOs and measure canonical JSON+LF under
0..2097152 bytes. Zero is checked after authentication and participant visibility.
Error returns contain zero DTOs, never a partial result. `ReadVersion` returns
`VersionContent{Metadata,Bytes}`; the detached bytes have `json:"-"` and are not
part of JSON exports. Empty lists are `[]`; inapplicable nullable fields remain
present as null. Document/manifest hashes describe exact content.

`LedgerError` exposes only `Code` and `HTTPStatus`; `Error()` is the closed code.
There is no arbitrary SQL/driver text in public errors. COMMIT_UNKNOWN means the
client cannot classify the outcome; it does not mean rollback. Resolve a
mutation by repeating the same command and key, not by choosing a new key.
There is no automatic retry. A definite SQL abort is reported separately.
