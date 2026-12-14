# AGENTS.md

This Go library provides gRPC services, workers and Open Code Protocol (OCP) integrations for Flipcash's self-custodial wallet. A parent application wires them. Ignore local `cmd*/` and `main.go` entry points.

Start with the domain's `server.go`, `store.go` and `model.go`. Read and maintain their comments as specifications, including deliberate omissions.

If a task assignment explicitly specifies its own procedure (which checks to run, how to pin a dependency), follow it where it differs from the procedures here. It never loosens a safety rule in this file.

## Building, testing and safety

Never read or expose real secrets, credentials, credential files or private keys. Never modify production or shared infrastructure, operate on production data, initiate real financial transactions or disturb another session's resources. Dependency downloads, synthetic credentials, locally generated test identities and isolated tests are fine within these limits.

Use the Go version in [go.mod](go.mod). Never commit machine-local development replacements or workspace overrides.

Before integration tests or manual Prisma use, verify that `go.mod` and `go.sum` have no staged or unstaged changes. Integration adds the Prisma CLI to both files, which can mask dependency problems. Never commit the CLI.

Start Docker and run these checks in order from the repository root.

```sh
go build ./...
go mod tidy -diff
make test-integration
```

`make test` runs ordinary tests. [CI](.github/workflows/test.yml) runs `make test-integration`, which adds Docker store tests. The harnesses schedule both Postgres and DynamoDB Local test containers to expire after 120 seconds. Go's integration test timeout is five minutes per package.

For manual Prisma use, run the same pinned `go get` command from the root [Makefile](Makefile) under `test-integration`.

After either operation, even on failure or interruption, restore only tooling edits. Use `git restore --source=HEAD -- :/go.mod :/go.sum` only after verifying it preserves all other work.

External tests require explicit authorization and the same safeguards. The `claude` tag calls Anthropic and may need untracked fixtures. `androidIntegration` uses Google credentials. For `cdpsandbox`, send only synthetic data and documented magic values to Coinbase Sandbox and delete every customer created, even on failure.

## Stores and transactions

Preserve sentinel errors, stored encodings, keys, enum values and distinctions between absent and zero values. Update every applicable memory, Postgres, DynamoDB and cache implementation. Extend shared `tests/` conformance suites across backends with resets. Keep [backend-specific contention and failure tests](chat/dynamodb/store_test.go). Test RPCs with `testutil.RunGRPCServer`.

Postgres stores use pgx SQL. Call `pg.SetupGlobalPgxPool` with the stores' pool or [ExecuteTxWithinCtx](database/postgres/tx.go) runs without a transaction. Never nest `ExecuteTxWithinCtx`. Pass the callback context through every layer, including reads. Verify each query uses the transaction via `pg.ExecuteInTx`. Lost context can start another transaction. Direct pool queries bypass it. Return errors to trigger rollback, propagate commit failures and test rollback on Postgres.

Enforce uniqueness and monotonic updates with constraints and conditional writes. Commit related counters, versions and records atomically. Preserve strong reads where required. Eventually consistent indexes cannot establish authorization or uniqueness.

## Schemas and migrations

In DynamoDB [table definitions](chat/dynamodb/table.go), define LSIs at creation. Omit sparse index keys from unrelated items. `CreateTables` won't add GSIs to existing tables. Coordinate separate provisioning and wait for ACTIVE before shipping readers.

Use Prisma for the [Postgres schema](database/prisma/schema.prisma) and migrations. Never run `make generate`, `make deploy` or the shared `make db`. Generating the unused, ignored Go client can break builds and reintroduce Prisma during tidy.

In `database/`, set `DATABASE_URL` in an isolated `.env` to point only at your disposable local Postgres container with a unique name and loopback port. Wait for TCP readiness. Set `name` to a descriptive snake_case name and clear the inherited URL. Even create-only uses a shadow database and applies pending migrations.

```sh
env -u DATABASE_URL go run github.com/steebchen/prisma-client-go migrate dev --create-only --skip-generate --name "${name:?}"
```

Review and commit SQL with the schema. Preserve published migrations. Timestamp new migrations after upstream ones, retaining order and hand edits. After reordering or editing applied migrations, verify a fresh database yields an empty check migration. Discard it and clean up your resources.

## Correctness and concurrency

Preserve protobuf widths (32-byte account public keys, 16-byte UUID user IDs) and each store's encodings. Follow each domain's contracts and tests to preserve identifier widths, deterministic derivation, canonical participant ordering, hash domain separation and idempotency guarantees.

Enforce uniqueness at creation. Resolve authorized retries from stored state. Reject cross-sender message replays and retain deduplication records through all supported retry windows. Update index keys atomically with authoritative records. For versioned changes such as roster and viewer state, increment by exactly one per change, never on no-ops or replays. Only the winning write publishes. Refetch on version gaps.

## Payments

Read direct payment destinations only through [intent.GetDirectPayment](intent/chat.go). Before money moves, validate intent shape, payer, destination owners, chat, eligibility, currency and amounts against authoritative records. Check each validator's contract and [tests](intent/integration_test.go) for exceptions. Use integer quarks and preserve mint precision, currency-specific bounds, rounding and tolerances.

For requested payments and returns, generate cryptographically random 32-byte intent IDs. Persist them and disclose unused IDs only to authorized payers. Keep unused IDs out of logs, messages, events and pushes. Validate against the stored ID and parties. Enforce intent uniqueness atomically with the transfer to prevent concurrent double payment.

## Authentication, authorization and privacy

Preserve `flipcash2-protobuf-api` and `ocp-protobuf-api` contracts, validation interceptors, wire compatibility and stream order. Verify Ed25519 signatures over the exact enclosing message serialized with `auth` unset, then restore it. Verify optional auth when present. Authenticate `StreamEvents` on the first message's `Params`. [Account authorization](account/authorizer.go) resolves identity. Check resource permissions separately.

Share [chat.Access](chat/access.go) across services. Never cache group membership in the store. Reserve `Reads()` for content reads. It briefly caches positive group membership. Invalidate locally on removal and expect bounded lag elsewhere. Hits must never extend the window. Bound positive rule admissions separately. Require fresh membership checks for writes, speech, credential issuance, viewer membership reports, roster proofs and preview streams.

Let chat determine encryption. Require encrypted user messages in DMs and keyed private groups, plaintext in public groups. Require a key for private group speech. Keep ciphertext opaque. Server messages and payment metadata may be plaintext. Redact after media hydration and fail closed across responses, nested messages and [streams](redact/event.go).

Pass the same `teamUserID` throughout. Forbid client messages to team DMs, proof openings with the team, team payments and team split debts. Exclude the team from event delivery, pushes, pointer and inbox writes. [Team-created private groups](flipcashteam/group.go) are server-readable. Bind signing to the team's first account key. Protect the separate [derivation secret](flipcashteam/crypto.go) that unlocks every such group. Preserve the derivation and secret for existing groups. Never log the signing key or derivation secret.

Never store or log [invite tokens](chat/invite.go). Verify envelope signatures against creator, chat and invite. At the [edge](edge/doc.go), strip internal RPC keys, replace `x-forwarded-for` with the resolved address and sanitize new trusted headers. Never log bodies, header values or client addresses there.

Keep [KYC submissions](kyc/coinbase/server.go) out of storage, logs and errors. Disable request logging interceptors. Log only safe identifiers and Coinbase status, type and correlation ID. Exclude invalid submissions, IPs and provider free text. Preserve conservative age checks to prevent permanent blocks, verified contact requirements and trusted requester IP validation. Use separate CDP keys for KYC and app JWTs. Sign only exact [allowlist](thirdparty/coinbase.go) matches.

## OCP and asynchronous processing

Preserve IAP registration and antispam gates. Verify [moderation attestations](moderation/validator.go) against the expected signer, content hash, age and server-selected kind. Accept missing kinds only under the legacy compatibility flag.

Expect concurrent, out-of-order, at-least-once OCP task delivery. [Reload authoritative intents](task/chat.go) and deduplicate effects durably. Record requested payments or mark returns before posting their cash messages, even if eligibility has since changed. Resume partial work on retry using the task UUID as client message ID. Propagate failures, including malformed input.

Publish DM updates per eligible user, shared group updates once per chat and blob updates only to their owner. Page group pushes. Delivery is best effort. Reconcile missed events from durable state.

## Conventions

Propagate contexts, deadlines and cancellation. Bound detached post-commit work. In each potentially traced goroutine call `ocp_metrics.NewGoroutineContext(ctx)` once and use only that context. Sharing New Relic transaction references loses spans. Import OCP metrics as `ocp_metrics` in the final block with OCP and local packages. Use structured `zap` logging and gRPC `status` and `codes` for transport errors.

## Commits and PRs

Use `type(scope): summary` for every commit subject and PR title. Choose `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `chore`, `ci` or `build`. The optional scope names the area. Start the imperative summary lowercase. Mark breaking changes with `!` after the type or scope.

PRs are squash-merged to `main`.
