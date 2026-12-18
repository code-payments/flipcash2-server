# AGENTS.md

This Go library provides gRPC services, workers and Open Code Protocol (OCP) integrations for Flipcash's self-custodial wallet. A parent application wires them. Ignore local `cmd*/` and `main.go` entry points.

Start with the domain's `server.go`, `store.go` and `model.go`. Read and maintain their comments as specifications, including deliberate omissions.

If a task assignment explicitly specifies its own procedure (which checks to run, how to pin a dependency), follow it where it differs from the procedures here. It never loosens a safety rule in this file.

## Building, testing and safety

Never read or expose real secrets, credentials, credential files or private keys. Never modify production or shared infrastructure, operate on production data, initiate real financial transactions or disturb others' resources. Use isolated test data, synthetic credentials and locally generated identities. Dependency downloads are permitted within these limits.

Use the Go version in [go.mod](go.mod). Never commit machine-local development replacements or workspace overrides.

Before integration tests or manual Prisma use, ensure `go.mod` and `go.sum` have no staged or unstaged changes. Installing the Prisma CLI edits both and can mask dependency problems. Never commit it.

Start Docker and run these checks in order from the repository root.

```sh
go build ./...
go mod tidy -diff
make test-integration
```

`make test` runs ordinary tests. [CI](.github/workflows/test.yml) runs `make test-integration`, which adds Docker store tests. For manual Prisma use, first run the pinned `go get` from the root [Makefile](Makefile)'s `test-integration` target.

After either operation, even on failure or interruption, restore only tooling edits. Use `git restore --source=HEAD -- :/go.mod :/go.sum` only after verifying it preserves all other work.

External tests (`claude`, `androidIntegration`, `cdpsandbox`, `plaidsandbox`) require explicit authorization and the same safeguards. Send only synthetic data and documented magic values to Coinbase Sandbox. Delete every sandbox customer you create, even on failure.

## Stores and transactions

Keep memory, persistent and cache implementations consistent. Preserve sentinel errors, keys, enum values and distinctions between absent and zero values. Extend shared `tests/` conformance suites across backends and retain backend-specific contention and failure tests.

### Postgres transactions

Register the stores' pool with `pg.SetupGlobalPgxPool`. Without a global pool, [ExecuteTxWithinCtx](database/postgres/tx.go) silently runs the callback outside a transaction. Never nest it. Pass the callback context throughout and verify every read and write joins the transaction at sufficient isolation. Direct pool queries bypass it. Return errors to trigger rollback, propagate commit failures and test rollback on Postgres.

### DynamoDB consistency

Preserve required strong reads. Never rely on eventually consistent indexes for authorization or uniqueness.

## Schemas and migrations

Define DynamoDB LSIs at table creation. Omit sparse index keys from unrelated items. Check how each domain's `CreateTables` handles existing tables. Coordinate separate GSI provisioning where needed. Wait for ACTIVE before shipping readers.

Use Prisma for the [Postgres schema](database/prisma/schema.prisma) and migrations. Never run `make generate`, `make deploy` or the shared `make db`. Generating the unused Go client can break builds and reintroduce Prisma during tidy.

In `database/`, use an isolated `.env`. Point `DATABASE_URL` only at your disposable local Postgres container with a unique name and loopback port. Wait for TCP readiness. Set `name` to a descriptive snake_case name. Clear the inherited URL because even create-only applies pending migrations and uses a shadow database.

```sh
env -u DATABASE_URL go run github.com/steebchen/prisma-client-go migrate dev --create-only --skip-generate --name "${name:?}"
```

Review and commit SQL with the schema. Preserve published migrations. Timestamp new migrations after upstream ones, retaining order and hand edits. After reordering or editing applied migrations, verify a fresh database yields an empty check migration. Discard it and clean up your resources.

## Correctness and concurrency

Preserve protobuf identifier widths and each store's encodings. Follow domain contracts for deterministic derivation, canonical ordering and hash domain separation.

Enforce uniqueness and monotonic updates with constraints and conditional writes. Commit related records, counters, versions and index keys atomically. Resolve authorized retries from durable state, reject cross-sender replays and retain deduplication records throughout retry windows.

For versioned state changes, advance the affected version by one, never on no-ops or replays. Only the winning write publishes. Refetch on gaps.

## Payments

Consult the intent contracts and [tests](intent/integration_test.go). Before money moves, validate participants, destinations, eligibility and amounts against authoritative records. Read direct payment destinations only through [intent.GetDirectPayment](intent/chat.go). Preserve integer quarks, mint precision, bounds, rounding and tolerances.

Generate cryptographically random payment credentials and store them securely. Disclose unused credentials only to authorized payers. Keep them out of logs, messages, events and pushes. Validate against stored credentials and enforce intent uniqueness atomically with the transfer to prevent replay and double payment.

## Authentication, authorization and privacy

Preserve protobuf contracts, validation, authentication and stream semantics. Verify signatures against the required payload and signer, including optional authentication when present. Enforce resource permissions separately.

Centralize chat authorization through [chat.Access](chat/access.go). Allow brief caching of positive group membership only for content reads. Require fresh membership elsewhere. Never broaden authorization caching without explicit justification.

Let chat determine encryption. Keep ciphertext opaque except in [team-created private groups](flipcashteam/group.go), which the server can read. Redact after media hydration and fail closed across responses and streams.

Preserve the team's write-only role and payment restrictions. Keep its signing key separate from the group derivation secret. Maintain [cryptographic compatibility](flipcashteam/crypto.go) for existing groups. Never expose secret material.

Never persist or log raw secrets, bearer tokens or identity submissions. Follow the [KYC specification](kyc/coinbase/server.go) for validation, logging and credential separation. Disable KYC request logging and keep submissions out of errors. Sign Coinbase requests for apps only on exact [allowlist](thirdparty/coinbase.go) matches.

At the [edge proxy](edge/doc.go), sanitize all headers trusted by backends. Never log bodies, header values or client addresses there.

Preserve registration, antispam and moderation safeguards. Verify [moderation attestations](moderation/validator.go) against the intended content and its use. Keep legacy exceptions narrowly scoped.

## Asynchronous processing and events

Design tasks for concurrent, out-of-order, at-least-once execution. Deduplicate effects durably, preserve the order of dependent effects and resume partial work safely. Propagate failures for retry, including malformed input.

Publish events only to authorized audiences. Delivery is best effort. Support reconciliation from authoritative state.

## Conventions

Propagate cancellation and deadlines. Bound detached work. In each potentially traced goroutine call `ocp_metrics.NewGoroutineContext(ctx)` once and use only that context. Sharing New Relic transaction references loses spans.

## Commits and PRs

Use `type(scope): summary` for every commit subject and PR title. Choose `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `chore`, `ci` or `build`. The optional scope names the area. Start the imperative summary lowercase. Mark breaking changes with `!` after the type or scope.

PRs are squash-merged to `main`.
