# Source origin and verification scope

The primary Gemini 4 Argon HIGH generation reached MAX_TOKENS and was incomplete.
Only `protocol/commands.go` and `protocol/store.go` were complete file objects.
The incomplete schema tail was preserved privately as data, not executed or
repaired. No complete model-generated test file was received.

Codex support authored the missing `types.go`, `auth.go` and `schema.sql` from the
frozen contract after reading both complete modules as data. Native execution
then demonstrated two SQL DISTINCT/ORDER BY collation failures and an incorrect
bootstrap COMMIT transport classification. The narrow changes in the two
primary modules are those two collation expressions, one commit classifier and
two initializer connection-state guards. The latter were added after a real
caller-owned transaction probe: bootstrap had committed a sentinel, while
NewStore had aborted its caller transaction. Both now refuse busy/non-idle
connections with DB_BUSY before SQL and preserve the caller transaction.

Literal lifecycle/hash goldens and the contract were frozen before primary
generation. The 22 independent SDK test methods were finalized after generation
ended and before owner ingestion of the model source. Five supplemental SDK
tests were written after source ingestion for controlled COMMIT response loss,
runtime grants/immutability and caller-owned transaction preservation. Launcher, parser, HTTP and CLI integration tests
are Codex support; they are not attributed to the primary model output.

Controlled tests use a real PostgreSQL cluster and real pgx connections. They do
not prove production isolation, administrator tamper resistance, power-failure
recovery, every transport fault, legal validity or hosted-CI success. A local
module ZIP installed into a fresh Go module cache was tested outside the checkout
in a runtime without Go, C compiler, source checkout or dependency cache. That
core-only package proof predates final adapter integration; the final package
requires its own build/consumer gates.
