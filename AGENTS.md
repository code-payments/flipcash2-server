# AGENTS.md

This Go library provides gRPC services, workers and Open Code Protocol (OCP) integrations for Flipcash's self-custodial wallet. A parent application wires them. Ignore local `cmd*/` and `main.go` entry points.

Start with the domain's `server.go`, `store.go` and `model.go`. Read and maintain their comments as specifications, including deliberate omissions.

If a task assignment explicitly specifies its own procedure (which checks to run, how to pin a dependency), follow it where it differs from the procedures here. It never loosens a safety rule in this file.

## Building, testing and safety

Never read or expose real secrets, credentials, credential files or private keys. Never modify production or shared infrastructure, operate on production data, initiate real financial transactions or disturb another session's resources. Dependency downloads, synthetic credentials, locally generated test identities and isolated tests are fine within these limits.

Use the Go version in [go.mod](go.mod). Never commit machine-local development replacements or workspace overrides. Run these in order from the root.

```sh
go build ./...
go mod tidy -diff
make test-integration
```

`make test` runs the ordinary suite. [CI](.github/workflows/test.yml) runs `make test-integration`, which includes it and adds Docker store tests. Postgres and DynamoDB Local containers expire after 120 seconds. [Postgres tests](database/prisma/test/util.go) apply migrations to their own containers.

The [integration target](Makefile) first runs `go get github.com/steebchen/prisma-client-go@v0.47.0`, which can mask module problems. For integration or manual Prisma use, start with no staged or unstaged module changes. Afterward, even on interruption, verify only tooling changes remain before running `git restore --source=HEAD -- :/go.mod :/go.sum`. Preserve unrelated edits. Never commit the CLI.

External test tags require explicit authorization and the same safeguards. `claude` calls Anthropic and sometimes needs untracked moderation fixtures. `androidIntegration` uses Google credentials. `cdpsandbox` calls Coinbase Sandbox. Use only synthetic data and documented magic values there and delete every customer created, even on failure.

## Stores and transactions

Preserve sentinel errors, stored encodings, keys, enum values and distinctions between absent and zero values. Update every applicable memory, Postgres, DynamoDB and cache implementation. Extend shared `tests/` conformance suites across backends with resets. Keep [backend-specific contention and failure tests](chat/dynamodb/store_test.go). Test RPCs with `testutil.RunGRPCServer`.

Postgres stores use pgx SQL. Call `pg.SetupGlobalPgxPool` with the stores' pool or [ExecuteTxWithinCtx](database/postgres/tx.go) runs without a transaction. Never nest `ExecuteTxWithinCtx`. Pass the callback context through every layer, including reads. Verify each query uses the transaction via `pg.ExecuteInTx`. Lost context can start another transaction. Direct pool queries bypass it. Return errors to trigger rollback, propagate commit failures and test rollback on Postgres.

Enforce uniqueness and monotonic updates with constraints and conditional writes. Commit related counters, versions and records atomically. Preserve strong reads where required. Eventually consistent indexes cannot establish authorization or uniqueness.

## Schemas and migrations

For DynamoDB, update the domain's [table definitions](chat/dynamodb/table.go). Omit sparse index key attributes from unrelated items. Define LSIs at table creation. `CreateTables` won't add GSIs to existing tables. Coordinate separate provisioning and wait for ACTIVE before shipping readers.

Use Prisma for the [Postgres schema](database/prisma/schema.prisma) and migrations. Never run `make generate`, `make deploy` or the shared `make db`. Go still builds the unused, ignored client in `database/prisma/db/`. Generating it can break builds and reintroduce Prisma during tidy.

In `database/`, point `DATABASE_URL` in an isolated `.env` only at your disposable local Postgres instance with a unique container name and loopback port. Wait for TCP readiness. Use the temporary CLI above. Run `make format` and set `name` to a descriptive snake_case name. Clear inherited URLs to prevent overrides.

```sh
env -u DATABASE_URL go run github.com/steebchen/prisma-client-go migrate dev --create-only --skip-generate --name "${name:?}"
```

Prisma uses a shadow database and applies pending migrations before generating SQL. Review and commit SQL with the schema. Preserve published migrations. Timestamp new ones after upstream migrations, preserving order and hand edits. After reordering or editing applied migrations, verify a fresh database yields an empty check migration. Discard that migration and clean up your own resources.

## Correctness and concurrency

- Preserve raw 32-byte public keys and 16-byte UUID user IDs. Enforce [chat ID widths](chat/model.go) by type. Derive 32-byte DM IDs from type and canonical participants. For client requests, derive 16-byte group, poll and payment request IDs from creator and 16-byte idempotency key. Preserve hash namespaces and encodings. Enforce uniqueness at creation and return the stored result on retry.
- Increment roster and viewer state versions by exactly one per change, never on no-ops or replays. Only the winning write publishes the change. Apply consecutive updates and refetch on gaps.
- Accept [votes](poll/model.go) only before closing, bound vote writes and leave room for clock skew before a strongly consistent tally. Deduplicate by chat and client message ID for at least 30 days and through `poll.SendRetryWindow`. Reject cross-sender replays.
- Commit private [archive state](chat/archive.go) and feed folder keys together, independent of roster version. Only explicit unarchive restores the inbox during membership. Departure clears the archive. Suppress pushes and badge increments. Keep DM delivery and user topics unchanged. Follow archived group topics per stream only during `FollowArchive` and its linger. Reconcile archives alongside memberships.

## Payments

Read direct payment destinations only through [intent.GetDirectPayment](intent/chat.go). Before money moves, validate intent shape, payer, recipient owners, chat, currency and amounts against authoritative records. Group payments require speaker standing and distinct recipients among other members. Preserve integer quarks, mint precision, currency-specific bounds, rounding and tolerances. Use `send.MinimumTransferValue` for minor units. Payment requests require positive whole minor units.

Opening an ordinary DM by payment requires the recipient's fee or the currency preset minimum if unset. [StartChat](chat/create.go) accepts fresh shared private group proof instead of payment. Proof never discounts a payment. Neither path checks blocks or repeats the opening gate for existing DMs. Only the recorded opening payment can offer a return, even under races and retries.

Store random 32-byte payment and return intent credentials to prevent preemption. For open requests, [GetPaymentIntentId](paymentrequest/server.go) requires full read access and an eligible unpaid payer. Draw split IDs at creation and collection IDs on first issuance to a non-creator member. Reveal a [return ID](messaging/payment_return.go) only to the original receiver. Keep unused credentials out of logs, ordinary reads, events and pushes. Verify stored ID, parties, eligibility and full amount within tolerance. OCP's transactional intent uniqueness prevents double payment.

## Authentication, authorization and privacy

Preserve the `flipcash2-protobuf-api` and `ocp-protobuf-api` contracts, validation interceptors, wire compatibility, results and stream ordering. Verify Ed25519 signatures over the exact serialized enclosing message with `auth` unset, restoring it afterward. Authenticate `StreamEvents` on the first message's `Params`. Verify optional auth whenever supplied. [Account authorization](account/authorizer.go) resolves identity. Check resource permissions separately.

Share [chat.Access](chat/access.go) across services. Reserve `Reads()` for content reads. Only positive group membership is remembered, briefly. Hits never extend that window. Invalidate locally on removal. Other servers and racing reads may lag. Use fresh membership for writes, speech, credential issuance, viewer membership reports, roster proofs and preview streams. Bound positive listener and speaker rule admissions separately. Members retain reading rights and membership if they stop satisfying rules. Read applicable bans and silences consistently on each check. Silenced members can still delete their own messages. The [store cache](chat/cache/store.go) holds immutable facts and a send-activity lower bound. Never cache group membership there.

Let chat determine encryption. User messages require ciphertext in DMs and keyed private groups, plaintext in public groups. Gate private speech on key availability. Keep ciphertext opaque. Server messages and payment metadata can be plaintext. Redact after media hydration and fail closed on errors across responses, nested messages and [streams](redact/event.go).

Pass the same `teamUserID` explicitly throughout. Forbid client messages to team DMs, proof openings with the team, team payments and team split debts. Exclude the team from event delivery, pushes, pointer and inbox writes. [Team-created private groups](flipcashteam/group.go) are server-readable. Members can speak from creation. The team encrypts posts. Nobody else joins. Departure permanently ends delivery. Bind the team's signing key to its first account key and wrap for the user's first key. Keep the [group derivation](flipcashteam/crypto.go) and secret stable for existing groups. That secret unlocks every such group. Separate it from the signing key. Never log either.

Never store or log [invite tokens](chat/invite.go). Log only invite IDs. Verify the envelope signature against the creator, chat and invite. At the [edge](edge/doc.go), strip internal RPC keys and sanitize every new trusted header. Replace `x-forwarded-for` with the resolved address. Never log bodies, header values or client addresses there.

Keep [KYC submissions](kyc/coinbase/server.go) out of storage, logs and errors. Disable request logging interceptors there. Log only safe identifiers and Coinbase status, type and correlation ID. Never log invalid submissions, IPs or provider free text. Preserve conservative age checks to prevent permanent blocks, verified phone and configured email checks, and trusted requester IP validation. Use separate CDP keys for KYC and app JWTs. `thirdparty.GetJwt` signs only [allowlisted requests](thirdparty/coinbase.go) matching method and concatenated host and path exactly, without normalization.

## OCP and asynchronous processing

Preserve IAP registration and antispam gates. Verify [moderation attestations](moderation/validator.go) against the expected signer, content hash, age and server-selected kind. Accept missing kinds only under the legacy compatibility flag.

Handle concurrent, at-least-once OCP tasks. [Reload intents](task/chat.go), deduplicate effects durably and use the task UUID as cash message client ID. Record requested payments (even after closure or expiry) or mark returns before posting their cash messages. Retry incomplete work even when recording becomes a no-op. Return failures including malformed input.

Publish DM updates per eligible user and shared group updates once per chat. Assemble group feeds on read and page push recipients. Delivery is best effort. Only the winning transition publishes terminal [blob updates](blob/event.go), solely to the owner. Reconcile with `GetBlobs`. Blob workers need event forwarding and CloudFront signing with S3.

## Conventions

Propagate contexts, deadlines and cancellation. Bound detached post-commit work. In each potentially traced goroutine call `ocp_metrics.NewGoroutineContext(ctx)` once and use only that context. Sharing New Relic transaction references loses spans. Import OCP metrics as `ocp_metrics` in the final block with OCP and local packages. Use structured `zap` logging and gRPC `status` and `codes` for transport errors.

## Commits and PRs

Use `type(scope): summary` for every commit subject and PR title. Choose `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `chore`, `ci` or `build`. The optional scope names the area. Start the imperative summary lowercase. Mark breaking changes with `!` after the type or scope.

Squash merges use the commit subject for one commit and the PR title for several. Summarize the whole change. GitHub appends `(#N)`.
