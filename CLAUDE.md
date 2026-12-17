# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Overview

Flipcash server is a Go monolith providing gRPC services and workers that power the Flipcash self-custodial mobile wallet. It is built on top of the **Open Code Protocol (OCP)** and extends it through integration interfaces. It is a **library package**: servers and workers are instantiated and registered by a parent application, which also does the wiring (shared instances, required constructor arguments).

## Commands

```bash
make test                                        # unit tests (in-memory stores)
make test-integration                            # integration tests (Docker: Postgres + DynamoDB Local)
go test -cover -count=1 ./push/...               # one package
go test -run TestPush_MemoryServer ./push/memory/  # one test
go test -tags integration -count=1 ./chat/dynamodb/...  # one package's integration tests
go fmt ./... && go vet ./...                     # lint
```

Build tags:
- `integration` — every `postgres/` and `dynamodb/` store test. CI (`.github/workflows/test.yml`) runs `make test-integration`, so these must pass, not just `make test`.
- `claude` — `moderation/claude/client_test.go`; hits the real Anthropic API, needs `ANTHROPIC_API_KEY` (some cases also need untracked fixture files named by `MODERATION_*_FIXTURES` env vars).
- `androidIntegration` — `iap/android/verifier_test.go`, needs real Google credentials.
- `cdpsandbox` — `cdp/customers/sandbox_test.go`, `cdp/payments/sandbox_test.go` and `kyc/coinbase/memory/sandbox_test.go`; call Coinbase's real Sandbox, need `CDP_SANDBOX_KEY_FILE`, and the payments one also `CDP_SANDBOX_PAYMENTS_FIXTURES` (an untracked file of values Coinbase has not published: never put them in the repository). They send only Coinbase's test values and delete every customer they create; keep it that way.
- `plaidsandbox` — `plaid/sandbox_test.go` and `bank/plaid/memory/sandbox_test.go`; call Plaid's real Sandbox (never Production), need `PLAID_CLIENT_ID` and `PLAID_SECRET` (Sandbox keys). They use only Sandbox institutions and test users and remove every Item they create; keep it that way. The webhook tests are skipped unless Plaid can reach them, by `PLAID_WEBHOOK_URL` and `PLAID_WEBHOOK_LISTEN` (see `bank/plaid/memory/sandbox_test.go`).

Integration-test mechanics:
- Postgres: `database/prisma/test.NewTestEnv()` starts a container and applies migrations by shelling out to `go run github.com/steebchen/prisma-client-go migrate deploy` in `database/`. `make test-integration` pins that module with `go get` first.
- DynamoDB: `database/dynamodb/test.NewTestEnv()` starts `amazon/dynamodb-local` with a 120s auto-kill, so a single package's integration run must finish inside that window.

Database (run from `database/`; loads `database/.env`, copy `example.env`, for `DATABASE_URL`): `make generate` (Prisma Go client after schema changes), `make migrate` (create a migration without applying), `make deploy` (apply pending), `make studio`, `make db` (local Postgres for manual testing, not used by tests).

`.gitignore` ignores `cmd*/` and `main.go`: anything under `cmd/` is local-only. Don't rely on it existing and don't try to commit it.

## Architecture

### OCP integrations

- `intent.Integration` — which intents are allowed and their app metadata (DM, group and contact-DM payments, reaction boosts, requested payments, return payments); schedules the task that posts each payment's cash message. Destinations are read only through `intent.GetDirectPayment`.
- `task.Executor` — runs the tasks scheduled above (cash messages, boost recording, requested-payment and return recording). Delivery is at-least-once and concurrent; idempotency comes from using the task UUID as the client message ID. Malformed input is returned and retried, never dropped.
- `antispam.Integration` — registration (IAP-gated) and anti-spam policy for opens, launches, payments and swaps.
- `swap.Integration` — localized pushes on swap submit/finalize.
- `geyser.Integration` — external deposit detection and pushes (ignores deposits under $0.01).
- `moderation.Integration` — validates signed moderation attestations; each attestation names the content kind it was moderated as, and must match the kind OCP uses the field as.
- Workers (OCP `worker.Runtime`): `blob.Worker` (one per content kind), `poll.Worker` (tally), `paymentrequest.Worker` (expiry), `bankplaid.Worker` in `bank/plaid/` (disconnects bank connections left behind).

### Packages

gRPC services: `account/` (registration, keys, user flags), `activity/` (feed), `chat/` (chat metadata, membership, feeds, rules, private groups, lobby, invites, moderation, pins, mute, archive), `messaging/` (messages, pointers, reactions and boosts, payment return offers, typing; `sender.go` is the transport-free engine for server-initiated messages), `blob/` (user media, S3 + CloudFront signed URLs, end-to-end encrypted blobs), `poll/`, `paymentrequest/`, `blocklist/`, `contact/` (deprecated), `event/` (bidirectional event streams, chat previews), `push/`, `profile/`, `moderation/` (providers in `claude/`, `hive/`, `composite/`, `noop/`), `resolver/`, `settings/`, `thirdparty/` (Coinbase JWTs for the apps), `kyc/coinbase/` (KYC via Coinbase's Customers API; the package doc in `server.go` is the spec), `bank/plaid/` (US bank accounts linked through Plaid, the HTTP handler for Plaid's webhooks, the cleanup worker, and processor tokens and the in-process `Links` for payouts; the package doc in `server.go` is the spec), `community/`, `reporting/` (stub), `iap/`, `email/`, `phone/`.

Supporting: `auth/`, `flipcashteam/` (the Flipcash team account and its welcome: `DmWelcomer` sends it in a DM and is live; `GroupWelcomer` sends it in a per-user private group and is built but not yet used), `badge/`, `balance/` (OCP balance reads), `cdp/` (CDP JWTs, webhook verification, and the signed REST client and errors shared by its two typed clients: `customers/` for KYC, and `payments/` for customers' Coinbase accounts and deposit addresses, ACH payment methods, and transfers to a bank or a wallet, which no service uses yet; in-process fakes in `customers/customerstest` and `payments/paymentstest`), `plaid/` (Plaid API client for bank linking, for Auth and, for Coinbase, Identity, and webhook verification; never logs a token; in-process fake in `plaid/plaidtest`), `cluster/` (multi-server coordination on DynamoDB; design in `cluster/model.go`; `internalrpc/` for API-key-authed forwarding), `database/`, `model/`, `localization/`, `social/x/`, `protoutil/`, `redact/`, `rpc/`, `send/` (per-currency presets; `MinimumTransferValue` is a currency's minor unit), `testutil/`.

### Repository pattern

```
domain/
  server.go          # gRPC service
  store.go           # Store interface
  model.go           # domain models
  memory/            # in-memory store (unit tests)
  postgres/          # Postgres store (most domains)
  dynamodb/          # DynamoDB store; table.go holds table/GSI defs + CreateTables(...);
                     # common_test.go (//go:build integration) starts dynamotest
  cache/             # optional caching decorator
  tests/             # shared test suites: RunStoreTests / RunServerTests
```

**Add new test cases to the shared `tests/` suite**, not to one backend's driver file; per-backend `*_test.go` files are thin wrappers that build a store and call the suite with a `reset()` teardown.

**Storage split:** most domains use Postgres (Prisma schema in `database/prisma/schema.prisma`; Prisma Client Go plus pgx/v5 for raw SQL; transactions via `database.ExecuteTxWithinCtx`). Chat, messaging, blob, badge, blocklist, cluster, poll, payment requests, Coinbase KYC and bank links use **DynamoDB** (`aws-sdk-go-v2`), with table definitions in each package's `dynamodb/table.go`, not Prisma.

DynamoDB hazards:
- Many tables use **sparse GSIs**: any new item type written into an indexed partition (e.g. a `#meta` item) must omit the indexed attributes or it leaks into the index.
- `CreateTables` leaves an existing table as is, so a new GSI on a live table is added out of band by infrastructure, and must be ACTIVE before code that reads it ships. An LSI exists only from table creation.
- `#meta` items with a `version` compare-and-set are the standard pattern for counts and summaries updated in the same transaction as the change.

### Cross-cutting invariants

- **Chat ID length is the type discriminator:** 32 bytes = DM (hash of the member set), 16 bytes = group. DM paths reject 16-byte IDs and vice versa. Group, poll and payment request IDs are derived from the creator and the request's `IdempotencyKey`, so a retried create is answered from the stored record.
- **Permissions live in one place, `chat.Access`** (`chat/access.go`), a single instance shared by the chat, messaging, poll, payment request, blob and event servers. Gates: `CanListen`, `IsMember`, `CanSpeak` / `SpeakerStanding` (which also says whether the chat takes plaintext or encrypted content), and `SharePrivateGroup` (the roster proof for opening a DM). Nothing outside `chat/` should decide what makes a chat take encrypted content. Reads that only return a chat's content (messages, reactions, pins, roster, polls, payment requests) ask through `Access.Reads()`, which remembers a positive group membership for 5s; writes, speech, credentials, `GetChat` and previews ask `Access` itself, always fresh. Members are grandfathered: rules are evaluated against current state, and nothing removes a member who stops satisfying them.
- **Versions are state, not deltas:** a real change moves a version by exactly one, a no-op never moves it, and an event is published only by the write that made the change, never on a no-op or a replayed retry. Clients apply a change only at their version + 1 and refetch on a gap.
- **Writes are conditional and monotonic** so retries and at-least-once delivery are safe. Prefer a DB constraint plus error translation over pre-emptive locking.
- **The team account** (`flipcashteam`) is identified by a `teamUserID` passed as a **required** constructor argument (chat stores, `chat.NewRuleEvaluator`, `chat.NewServer`, `chat.NewHydrator`, `messaging.NewSender`, `paymentrequest.NewServer`, `intent.NewIntegration`), since chat and messaging cannot import `flipcashteam`. It has no client and is write-only: nobody can message its DM or pay it (a split never names it as a debtor), and it gets no events, pushes (in DMs or groups) or pointer/inbox writes. In the private group it creates for a user (a welcome group), the user may write like any member; the group is keyed from creation, has no lobby, and nobody joins it (`chat.Access.teamCreated`); the user may leave it, for good, and is sent nothing there after (`flipcashteam.ErrLeftWelcomeGroup`).
- **Encryption:** DMs and keyed private groups take encrypted content only; public groups take plaintext only. The server never reads ciphertext. Server-written messages (`messaging.Sender`) are plaintext. The one exception is a welcome group (`flipcashteam/group.go`): the server derives its chat key from a dedicated secret and the chat ID, wraps the user's copy as the team, and posts into it encrypted as the team, so it can read what is said there.
- **Redaction** happens at one chokepoint per server (`messaging.Server.present`, `chat.Server.hydrate`'s last-message step, `redact.ChatUpdate` for streams), after media hydration. A message that cannot be redacted fails the read; it never leaks.
- **Events:** DM updates fan out per member on the user topic; group updates publish once on the chat topic. Group sends never fan out to the roster; the group feed is assembled at read time and pushes walk the roster in pages. A blob reaching READY or REJECTED is sent as a `BlobUpdate` to its owner's user topic by `blob.Finalizer`, only from the write that made that change (best-effort; clients reconcile with `GetBlobs`), so the process running `blob.Worker` needs event forwarding and the CloudFront signing key.
- **Archives** (`chat/archive.go`, `event/archive.go`) are a user's private setting, on their ViewerState (moves its version, never the roster's). The folder (inbox or archived) is part of the feed index hash keys (`by_feed`, `by_feed_activity`), rewritten in the same transaction as the archive, so record and folder never disagree. Only an explicit `UnarchiveChat` unarchives; nothing in the chat does, and leaving ends the archive with the membership. Archived chats get no pushes and no badge increments. Archived DMs stream as usual; an archived group's chat topic is followed only while that stream has `FollowArchive` on (plus a linger), and reconcile reads the user's archives as well as their memberships.
- **How a DM opens** (the team's welcome DM aside, `flipcashteam`): by the DM payment that initializes it, which must clear the recipient's DM fee (`intent/chat.go`) and whose task creates the DM and records it as the opener, or, with no payment, by `StartChat`'s DM variant given a roster proof: a private group both users are members of (`chat.Access.SharePrivateGroup`), refused for the team account. Blocks are not checked on either path. Only a recorded opener's cash message offers a return, so a DM opened with a proof never does. A proof never rides on a payment, and once a DM exists nothing about it is checked again.
- **Credentials are random and stored, never derived:** payment request intent IDs (a split share's, drawn at creation; a collection payer's, drawn on first `GetPaymentIntentId`) and return intent IDs are drawn at random so no one else can use them up, and are never on a read, event or push beyond what the proto names.
- `chat/cache` caches only what is fixed at creation (DM membership, a private group's rules). Public group rules, group membership, viewer state, key envelopes, lobbies and invites are never cached.

### Security-sensitive spots

- **KYC (`kyc/coinbase/`) stores and logs nothing a user submits.** No request-logging interceptor may run over that service; logs carry IDs and Coinbase's error status/type/correlation ID only, never a value or Coinbase's free-text message. Coinbase permanently blocks a customer reported as underage, so pre-checks must never let a bad date of birth through. The KYC CDP key must be separate from the one `thirdparty.GetJwt` signs with.
- **Plaid access tokens (`bank/plaid/`) are stored only encrypted**, by AWS KMS under a key used for nothing else (`bank/plaid/kms`), each bound to its user and connection. The names and forms of what it is bound to (`TokenOwner.Context`) must never change, and the key must never be lost: either makes every stored token unreadable. A token is decrypted only for a call to Plaid, and never logged.
- **Plaid's webhook endpoint (`bank/plaid/webhook.go`) is public.** Nothing is done about a webhook before `plaid.WebhookVerifier` has verified Plaid's signature of its body, and nothing of one that fails is logged but why. Its body and signature are never logged. It is mounted at a path with a random part that is not in this repository.
- `thirdparty.GetJwt` signs only an allowlist of Coinbase requests (`thirdparty/coinbase.go`); a new Coinbase call an app makes must be added before that app ships.
- **Invite tokens** (`chat/invite.go`) are never stored or logged; logs carry the invite ID only.
- **The team's private key and the team group key secret** (`flipcashteam.LoadTeamGroupKeySecret`, held in `WelcomeGroupConfig`) are never logged. The secret exposes the chat key of every private group the team creates, welcome groups and any later kind alike; the team key signs as @flipcash and opens any user's copy still wrapped by the team (apps replace it with their own on first read). The secret is separate from the team's signing key and never changes once such groups exist, or the server can no longer post into them (`deriveGroupKey`). `NewGroupWelcomer` checks at startup that the key pair is the team's first account key, the one clients resolve to open the user's envelope.

### Authentication

Two phases: `auth.Authenticator` verifies the Ed25519 signature (the request's `auth` field is zeroed during verification), then `auth.Authorizer` maps the public key to a user ID and checks permissions. Public keys are stored as raw 32 bytes; user IDs are UUIDs as bytes in `commonpb.UserId.Value`.

## Testing patterns

- Unit tests: in-memory stores with a `reset()` teardown, calling the shared `tests.Run*Tests`.
- Postgres integration: `TestMain` calls `prismatest.NewTestEnv()`; tests build a `pgxpool`, call `pg.SetupGlobalPgxPool`, and run the shared suite.
- DynamoDB integration: each `dynamodb/` package's `common_test.go` starts one `dynamotest.NewTestEnv()` (`github.com/code-payments/flipcash2-server/database/dynamodb/test`); each test calls `CreateTables(...)` with test table names and resets with the store's unexported `reset()`.
- gRPC servers: `testutil.RunGRPCServer(t, log, testutil.WithService(...), testutil.WithUnaryServerInterceptor(...))` over `bufconn`. Auth helpers live in each package's `tests/`.

## Protobuf APIs

- **flipcash2-protobuf-api** — Flipcash services.
- **ocp-protobuf-api** — OCP definitions.

`go.mod` sometimes carries pseudo-versions of `ocp-server` / `ocp-protobuf-api` and, during migrations, a temporary local `replace` directive. Check for a `replace` before assuming a build failure is local. Handlers rely on the proto's validation rules (enforced by OCP's validation interceptor) and don't repeat those checks.

## Conventions

- **Doc comments are the spec.** Design rationale and intentional gaps live in package, type and store doc comments (e.g. `cluster/model.go`, `chat/model.go`, `chat/rules.go`, `kyc/coinbase/server.go`), recorded in prose rather than as `TODO`s. Read them before changing behaviour, and update the comment that explains a behaviour when you change it.
- Errors: `google.golang.org/grpc/status` with `codes`.
- Logging: `go.uber.org/zap`, loggers passed to constructors.
- Goroutines: one started with a context that may carry a trace (any RPC or stream, OCP integration callback or traced worker tick, and anything they call) uses `ocp_metrics.NewGoroutineContext(ctx)`, once per goroutine, and only that context. ocp-server's `metrics` is always imported as `ocp_metrics`, in the last import block with the other OCP and flipcash2-server imports. New Relic keeps one span stack per transaction reference, so goroutines sharing one silently drop each other's spans.
- Prisma optional fields are pointers (`*string`, `*int`).

## Commits and PR titles

- Commit subjects and PR titles use conventional commits: `type(scope): summary`, with the summary in the imperative and starting lowercase. Types: `feat`, `fix`, `refactor`, `perf`, `test`, `docs`, `chore`, `ci`, `build`. The scope is optional and names the area, e.g. `feat(chat): implement the BatchAdvancePointer RPC`. Mark a breaking change with `!` after the type or scope.
- PRs are squash-merged, and GitHub appends `(#N)`. A PR with a single commit lands with that commit's subject; a PR with several lands with the PR title, which then summarizes the whole change. So every commit subject follows the format, not only the PR title.
- History before December 2026 uses plain imperative titles (`Implement the BatchAdvancePointer RPC (#356)`). Leave it as it is.
