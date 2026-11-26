# Protocolo Tramitação Ledger

A synthetic administrative custody ledger in Go and PostgreSQL 17. Sending a
case leaves custody with its origin until the destination acknowledges it.
Accept and cancel compete for one pending transfer; exact retries return the
original receipt even after custody changes again.

[Read the document custody project overview on LOFRANO Tecnologia (Portuguese)](https://lofranotecnologia.com.br/projetos/protocolo-tramitacao-ledger/)

[Português](README.pt-BR.md) · [SDK contract](docs/SDK.md) · [Code origin](docs/ORIGIN.md)

Use it to study a transactional handoff, compare idempotency with optimistic
revision checks, or verify immutable binary document versions. It implements a
small fixed workflow with synthetic units and actors. It does not implement SEI,
official NUP numbers, legal signatures, compliance, BPMN or external integration.

The demo creates and removes its **own fresh, isolated PostgreSQL cluster**. It
accepts no DSN, database URL, token, SQL, executable or directory from the user.
`InitializeNew` is only for such a fresh owned lab: it creates a cluster-wide
runtime role and changes PUBLIC schema/database grants. It must not be used as a
non-destructive namespace installer on a shared or existing database.

## Run the bounded demo

```sh
docker build -t protocolo-tramitacao-ledger:lab .
docker run --rm --network none --cap-drop ALL \
  --security-opt no-new-privileges --pids-limit 256 --memory 1g --cpus 2 \
  --read-only --tmpfs /tmp:rw,exec,nosuid,nodev,size=512m,uid=1000,gid=1000 \
  protocolo-tramitacao-ledger:lab protocolo-tramitacao-ledger demo --assert
```

After all assertions and cleanup, stdout contains exactly:

```json
{"complete":true,"schema":"protocolo-demo/1"}
```

Only `demo --assert` and `--help` are public CLI commands. Stdin is never read.
The demo uses a loopback HTTP server inside the container; it exposes no port,
public service, token administration or configuration endpoint. A successful
run is a local software demonstration, not a production or security guarantee.

For a clean checkout with Docker, `sh scripts/check.sh` performs preparation,
then native tests and the demo. `sh scripts/check.sh prepare` reconstructs the
image from the pinned official Go/PostgreSQL images and verified upstream Go
metadata; it can use network access. `sh scripts/check.sh test` and
`sh scripts/check.sh demo` reuse that image offline, with no host binds. No
private lab image/tag is required by the public workflow.

## What the ledger preserves

- Fixed case participants and actor-to-unit/role bindings. Outsiders receive the
  same closed 404 for an existing case and an absent case; auditors only read.
- One pending transfer. The origin retains custody until ACK. A return is a new
  transfer linked to a prior accepted transfer, not a reopened record.
- Retained document versions, including NUL and empty files. SHA-256 covers exact
  bytes. A pending transfer fixes a sorted manifest of the current versions.
- Atomic state, revisions, events, byte counters and receipts. Receipt lookup
  precedes current revision/custody checks, so an exact old retry still works.
- Repeatable-read exports of case, events, transfers and all version metadata.
  Exports omit file bodies, tokens, credential digests and retry keys.

Defaults admit at most 16 cases, 128 revisions per case, 16 documents per case,
8 retained versions per document, 256 KiB per version, 2 MiB retained per case
and 16 MiB retained overall. Explicit caps can lower these to zero; zero never
means default. Empty files remain valid under a zero byte cap. Send reserves
one remaining revision for accept or cancel. These are logical admission caps,
not quotas for PostgreSQL WAL, physical storage or elapsed time.

## Verification and limits

The independent SDK tests exercise literal receipts and hashes, old receipt
replay after later custody, binary retention, exact/zero limits, native lock
barriers for races and a whole export snapshot across a concurrent commit.
A definite PostgreSQL constraint fault checks rollback. Separate controlled
Unix-stream tests drop a real COMMIT response after server confirmation, check
`COMMIT_UNKNOWN`, and resolve a mutation using the same key. This does not model
power loss, every transport fault or a production PostgreSQL deployment.

The SDK borrows actual `*pgx.Conn` connections, one exclusive connection per
Store; the caller owns them. Runtime has a restricted LOGIN role, append-only
grants and a document immutability trigger. A database/host administrator can
change the installation. Authorization is in the application, not an RLS or
multi-tenant isolation claim for clients holding the runtime database role.

Only the pinned Linux x86_64 Go 1.27.3, pgx 5.12.0 and PostgreSQL 17.11 Linux stack has been
qualified. Full genuine notices are retained in `THIRD_PARTY`; the pinned runtime
also retains its distribution notices. No performance, customer, adoption or
production-use claim is made.
