package tests

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/account"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
	"github.com/code-payments/flipcash2-server/plaid/plaidtest"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
	"github.com/code-payments/ocp-server/metrics/noop"
)

// RunWorkerTests runs the shared test suite of the cleanup Worker over
// accounts, store and tokens, each test against fresh fakes of Plaid and
// Coinbase. What the worker cleans up is left behind by the Bank server, so
// it is tested with one. teardown resets the store, and is called after each
// test that has used it.
func RunWorkerTests(t *testing.T, accounts account.Store, store bankplaid.Store, tokens bankplaid.TokenCipher, teardown func()) {
	deps := serverDeps{accounts: accounts, store: store, tokens: tokens, teardown: teardown}
	for _, tc := range []struct {
		name string
		run  func(t *testing.T, deps serverDeps)
	}{
		{"LeftOver", testWorker_LeftOver},
		{"Abandoned", testWorker_Abandoned},
		{"RetriedMeanwhile", testWorker_RetriedMeanwhile},
		{"TriesAgain", testWorker_TriesAgain},
		{"Stuck", testWorker_Stuck},
		{"SeveralAtOnce", testWorker_SeveralAtOnce},
		{"Start", testWorker_Start},
		{"Stopped", testWorker_Stopped},
		{"DamagedRecords", testWorker_DamagedRecords},
		{"Metrics", testWorker_Metrics},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.run(t, deps)
		})
	}
}

const (
	// cleanupBatch is how many connections one tick of the worker lists.
	cleanupBatch = 32

	// cleanupAtOnce is how many of them it cleans up at once.
	cleanupAtOnce = 4

	// cleanupRetry is how long after a try that failed the worker's next one is.
	cleanupRetry = time.Hour
)

// tick runs the worker once, when the connections due are as given, longest due
// first, and requires it to take on as many as it should.
func (e *serverEnv) tick(takenOn int, due ...string) {
	e.t.Helper()
	requireListed(e.t, e.store, e.clock.Now(), 10*cleanupBatch, due...)
	taken, err := e.worker.Process(e.ctx)
	require.NoError(e.t, err)
	require.Equal(e.t, takenOn, taken)
}

// requireCleanupsFailed requires the worker to have failed n times so far.
func (e *serverEnv) requireCleanupsFailed(n int) {
	e.t.Helper()
	require.Len(e.t, e.logs.FilterMessageSnippet("Failed to clean up").FilterLevelExact(zapcore.WarnLevel).All(), n)
}

// leaveOver has a user refused at a bank of which the connection could not be
// disconnected, and returns that.
func (e *serverEnv) leaveOver(u testUser) string {
	e.t.Helper()
	publicToken, itemID := e.plaid.CreatePublicToken(creditOnly(e.newBank()))
	e.failNext("RemoveItem")
	e.requireCompletes(u, newKey(), publicToken, completeNoEligibleAccounts)
	e.requireHooksUsed()
	e.requireLeftOver(itemID)
	return itemID
}

// abandon has a user's CompleteBankLink stop once it has claimed the connection.
func (e *serverEnv) abandon(u testUser, spec plaidtest.ItemSpec) linked {
	e.t.Helper()
	l := linked{key: newKey()}
	l.publicToken, l.itemID = e.plaid.CreatePublicToken(spec)
	e.failNext("CompleteLink")
	_, err := e.complete(u, l.key, l.publicToken)
	requireInternal(e.t, err)
	e.requireHooksUsed()
	requireState(e.t, e.store, l.itemID, bankplaid.ConnectionPending)
	return l
}

// leaveUnreadable stores n connections due for cleanup whose token cannot be
// read, so none can ever be disconnected.
func (e *serverEnv) leaveUnreadable(n int) []string {
	e.t.Helper()
	items := make([]string, n)
	for i := range items {
		c := mustClaim(e.t, e.store, model.MustGenerateUserID(), e.clock.Now())
		e.clock.Advance(time.Millisecond)
		_, err := e.store.RefuseAttempt(e.ctx, c.user, c.key, bankplaid.AnswerDenied, e.clock.Now())
		require.NoError(e.t, err)
		items[i] = c.item
	}
	return items
}

// testWorker_LeftOver checks that a connection the server could not
// disconnect is, whatever stopped it, and that the ones links run on are not
// touched.
func testWorker_LeftOver(t *testing.T, deps serverDeps) {
	for name, fail := range map[string]func(*serverEnv){
		"plaid fails":       func(env *serverEnv) { env.plaid.FailNextOn(itemRemove, plaid.CodeInternalServerError) },
		"plaid answer lost": func(env *serverEnv) { env.plaid.LoseNextAnswer(itemRemove) },
		"not decrypted":     func(env *serverEnv) { env.failNext("RemoveItem") },
		"not deleted here":  func(env *serverEnv) { env.failNext("DeleteConnection") },
	} {
		t.Run(name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			other := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: env.newBank()})
			first := env.linkBank(u, plaidtest.ItemSpec{})
			env.clock.Advance(time.Second)
			fail(env)
			second := env.linkBank(u, plaidtest.ItemSpec{})
			env.requireHooksUsed()
			env.requireLeftOver(first.itemID)

			env.tick(1, first.itemID)
			env.requireDisconnected(first.itemID)
			env.requireCleanupsFailed(0)

			// Nothing is left, however late it gets.
			env.clock.Advance(365 * 24 * time.Hour)
			removals := env.count("RemoveItem")
			env.tick(0)
			require.Equal(t, removals, env.count("RemoveItem"))
			env.requireLive(other.itemID)
			env.requireLive(second.itemID)
			requireLinked(t, env.store, u.id, 2)
		})
	}
}

// testWorker_Abandoned checks that a connection no CompleteBankLink
// finished with is disconnected once its time is up and not before, that the
// attempt is then over, and that the user can link the bank again.
func testWorker_Abandoned(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	u := env.newUser()
	bank := env.newBank()
	left := env.abandon(u, plaidtest.ItemSpec{InstitutionID: bank})

	env.clock.Advance(bankplaid.PendingCleanupDelay - time.Nanosecond)
	env.tick(0)
	requireState(t, env.store, left.itemID, bankplaid.ConnectionPending)
	require.False(t, env.plaid.IsItemRemoved(left.itemID))

	env.clock.Advance(time.Nanosecond)
	env.tick(1, left.itemID)
	env.requireDisconnected(left.itemID)
	env.requireCleanupsFailed(0)

	attempt, err := env.store.GetAttempt(env.ctx, u.id, left.key)
	require.NoError(t, err)
	require.Equal(t, bankplaid.AnswerInvalidPublicToken, attempt.Answer)
	for range 2 {
		env.requireCompletes(u, left.key, left.publicToken, completeInvalidPublicToken)
	}
	requireLinked(t, env.store, u.id, 0)

	again := env.linkBank(u, plaidtest.ItemSpec{InstitutionID: bank})
	env.requireLive(again.itemID)
	env.tick(0)
}

// testWorker_RetriedMeanwhile checks that the worker and a late retry of
// the CompleteBankLink whose connection it cleans up never both have their way:
// the bank is linked and connected, or it is neither.
func testWorker_RetriedMeanwhile(t *testing.T, deps serverDeps) {
	newAbandoned := func(t *testing.T) (*serverEnv, testUser, linked) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		left := env.abandon(u, plaidtest.ItemSpec{})
		env.clock.Advance(bankplaid.PendingCleanupDelay)
		return env, u, left
	}

	// The retry finishes first.
	for method, takenOn := range map[string]int{
		"ClaimForCleanup": 0,
		"RefuseAttempt":   1,
	} {
		t.Run("retry ends before "+method, func(t *testing.T) {
			env, u, left := newAbandoned(t)
			env.beforeNext(method, func(context.Context) error {
				env.requireCompletes(u, left.key, left.publicToken, completeOK)
				return nil
			})
			env.tick(takenOn, left.itemID)
			env.requireHooksUsed()
			env.requireLive(left.itemID)
			env.requireCleanupsFailed(0)
			require.Zero(t, env.count("RemoveItem"))
			requireLinked(t, env.store, u.id, 1)

			env.clock.Advance(365 * 24 * time.Hour)
			env.tick(0)
			env.requireLive(left.itemID)
		})
	}

	// The worker is first, wherever the retry has got to.
	for _, method := range []string{"GetAttempt", "Decrypt", "GetAccounts", "CompleteLink"} {
		t.Run("worker ends before "+method, func(t *testing.T) {
			env, u, left := newAbandoned(t)
			env.beforeNext(method, func(context.Context) error {
				env.tick(1, left.itemID)
				return nil
			})
			env.requireCompletes(u, left.key, left.publicToken, completeInvalidPublicToken)
			env.requireHooksUsed()
			env.requireDisconnected(left.itemID)
			requireLinked(t, env.store, u.id, 0)
		})
	}

	// They go at it at once.
	t.Run("at once", func(t *testing.T) {
		env, u, left := newAbandoned(t)
		requireListed(t, env.store, env.clock.Now(), 10, left.itemID)
		together(
			func() { _, _ = env.worker.Process(env.ctx) },
			func() { _, _ = env.complete(u, left.key, left.publicToken) },
		)
		resp, err := env.complete(u, left.key, left.publicToken)
		require.NoError(t, err)
		if resp.BankLink != nil {
			env.requireLive(left.itemID)
			requireLinked(t, env.store, u.id, 1)
		} else {
			require.Equal(t, completeInvalidPublicToken, resp.Result)
			env.requireDisconnected(left.itemID)
			requireLinked(t, env.store, u.id, 0)
		}
	})
}

// testWorker_TriesAgain checks that a connection is cleaned up in the end
// whichever step fails or has its answer lost, and that the worker leaves it
// alone in between.
func testWorker_TriesAgain(t *testing.T, deps serverDeps) {
	type failure struct {
		name string
		fail func(*serverEnv)
	}
	var failures []failure
	for _, method := range []string{"ClaimForCleanup", "RefuseAttempt", "Decrypt", "RemoveItem", "DeleteConnection"} {
		failures = append(failures,
			failure{method + " fails", func(env *serverEnv) { env.failNext(method) }},
			failure{method + " answer lost", func(env *serverEnv) { env.loseNext(method) }},
		)
	}
	failures = append(failures,
		failure{"plaid fails", func(env *serverEnv) { env.plaid.FailNextOn(itemRemove, plaid.CodeInternalServerError) }},
		failure{"plaid limits", func(env *serverEnv) { env.plaid.FailNextOn(itemRemove, "RATE_LIMIT") }},
		failure{"plaid answer lost", func(env *serverEnv) { env.plaid.LoseNextAnswer(itemRemove) }},
	)

	for _, tc := range failures {
		t.Run(tc.name, func(t *testing.T) {
			env := newServerEnv(t, deps)
			u := env.newUser()
			left := env.abandon(u, plaidtest.ItemSpec{})
			env.clock.Advance(bankplaid.PendingCleanupDelay)

			tc.fail(env)
			requireListed(t, env.store, env.clock.Now(), 10, left.itemID)
			_, err := env.worker.Process(env.ctx)
			require.NoError(t, err)
			env.requireHooksUsed()
			env.requireCleanupsFailed(1)

			for range 2 {
				env.clock.Advance(cleanupRetry)
				_, err = env.worker.Process(env.ctx)
				require.NoError(t, err)
			}
			env.requireDisconnected(left.itemID)
			env.requireCleanupsFailed(1)
			env.requireCompletes(u, left.key, left.publicToken, completeInvalidPublicToken)
		})
	}

	t.Run("waits", func(t *testing.T) {
		env := newServerEnv(t, deps)
		left := env.leaveOver(env.newUser())
		for n := range 3 {
			env.failNext("RemoveItem")
			env.tick(1, left)
			env.requireHooksUsed()
			env.requireCleanupsFailed(n + 1)

			removals := env.count("RemoveItem")
			env.tick(0)
			env.clock.Advance(cleanupRetry - time.Nanosecond)
			env.tick(0)
			require.Equal(t, removals, env.count("RemoveItem"))
			env.clock.Advance(time.Nanosecond)
		}
		env.tick(1, left)
		env.requireDisconnected(left)
	})
}

// testWorker_Stuck checks that connections that can never be disconnected,
// more of them than a tick lists, neither hold up the ones behind them nor are
// given up on.
func testWorker_Stuck(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	stuck := env.leaveUnreadable(cleanupBatch + 1)
	env.clock.Advance(time.Second)
	left := env.leaveOver(env.newUser())

	env.tick(cleanupBatch, append(slices.Clone(stuck), left)...)
	env.requireLeftOver(left)
	env.tick(2, stuck[cleanupBatch], left)
	env.requireDisconnected(left)
	env.requireCleanupsFailed(len(stuck))
	env.tick(0)

	env.clock.Advance(cleanupRetry)
	taken, err := env.worker.Process(env.ctx)
	require.NoError(t, err)
	require.Equal(t, cleanupBatch, taken)
	for _, itemID := range stuck {
		requireState(t, env.store, itemID, bankplaid.ConnectionRemoving)
	}
}

// testWorker_SeveralAtOnce checks that workers that list the same connections
// share them out.
func testWorker_SeveralAtOnce(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	var left []string
	for range 5 {
		env.clock.Advance(time.Second)
		left = append(left, env.leaveOver(env.newUser()))
	}
	requireListed(t, env.store, env.clock.Now(), 10, left...)

	removals := env.count("RemoveItem")
	const workers = 3
	listed := meet(workers)
	for range workers {
		env.afterNext("GetConnectionsDueForCleanup", listed)
	}
	var mu sync.Mutex
	total := 0
	together(slices.Repeat([]func(){func() {
		taken, err := env.worker.Process(env.ctx)
		mu.Lock()
		defer mu.Unlock()
		total += taken
		if err != nil {
			t.Error(err)
		}
	}}, workers)...)
	env.requireHooksUsed()
	require.Equal(t, len(left), total)
	require.Equal(t, removals+len(left), env.count("RemoveItem"))
	for _, itemID := range left {
		env.requireDisconnected(itemID)
	}
	env.requireCleanupsFailed(0)
}

// start runs n workers until the function returned stops them, which requires
// them to end.
func (e *serverEnv) start(n int, interval time.Duration) (stop func()) {
	ctx, cancel := context.WithCancel(e.ctx)
	stopped := make(chan error, n)
	for range n {
		go func() { stopped <- e.worker.Start(ctx, interval) }()
	}
	return func() {
		e.t.Helper()
		cancel()
		for range n {
			select {
			case err := <-stopped:
				require.ErrorIs(e.t, err, context.Canceled)
			case <-time.After(10 * time.Second):
				e.t.Fatal("a worker did not stop")
			}
		}
	}
}

// requireCleanedUp waits for a running worker to have disconnected a connection.
func (e *serverEnv) requireCleanedUp(itemID string) {
	e.t.Helper()
	require.Eventually(e.t, func() bool {
		_, err := e.store.GetConnection(e.ctx, itemID)
		return errors.Is(err, bankplaid.ErrConnectionNotFound)
	}, 10*time.Second, 10*time.Millisecond)
	e.requireDisconnected(itemID)
}

// testWorker_Start checks that running workers get through more than one
// tick's worth without waiting, wait once there is nothing to do, go on after a
// failed listing, and stop when they are told to.
func testWorker_Start(t *testing.T, deps serverDeps) {
	for _, workers := range []int{1, 2} {
		t.Run(fmt.Sprintf("backlog, workers=%d", workers), func(t *testing.T) {
			env := newServerEnv(t, deps)
			stuck := env.leaveUnreadable(2 * cleanupBatch)
			env.clock.Advance(time.Second)
			left := env.leaveOver(env.newUser())
			requireListed(t, env.store, env.clock.Now(), 3*cleanupBatch, append(slices.Clone(stuck), left)...)

			// Workers that list the same ones have to share them out.
			listed := meet(workers)
			for range workers {
				env.afterNext("GetConnectionsDueForCleanup", listed)
			}
			stop := env.start(workers, time.Hour)
			env.requireCleanedUp(left)
			stop()
			env.requireHooksUsed()
		})
	}

	t.Run("waits", func(t *testing.T) {
		env := newServerEnv(t, deps)
		looked := func() int { return env.count("GetConnectionsDueForCleanup") }
		stop := env.start(1, time.Hour)
		require.Eventually(t, func() bool { return looked() > 0 }, 10*time.Second, time.Millisecond)
		time.Sleep(50 * time.Millisecond)
		stop()
		require.Equal(t, 1, looked())

		stop = env.start(1, time.Millisecond)
		require.Eventually(t, func() bool { return looked() > 5 }, 10*time.Second, time.Millisecond)
		stop()
	})

	t.Run("listing fails", func(t *testing.T) {
		env := newServerEnv(t, deps)
		left := env.leaveOver(env.newUser())
		env.failNext("GetConnectionsDueForCleanup")
		stop := env.start(1, 10*time.Millisecond)
		env.requireCleanedUp(left)
		stop()
		require.Len(t, env.logs.FilterMessageSnippet("Failed to list bank connections").All(), 1)
	})
}

// damagedStore is a store whose records do not agree, as no write leaves them.
// What is nil is the store's own.
type damagedStore struct {
	bankplaid.Store
	list   func(due []*bankplaid.Connection) ([]*bankplaid.Connection, error)
	claim  func(itemID string) (*bankplaid.Connection, error)
	refuse func(key bankplaid.IdempotencyKey) (*bankplaid.RefusedAttempt, error)
}

func (s *damagedStore) GetConnectionsDueForCleanup(ctx context.Context, asOf time.Time, limit int) ([]*bankplaid.Connection, error) {
	due, err := s.Store.GetConnectionsDueForCleanup(ctx, asOf, limit)
	if err != nil || s.list == nil {
		return due, err
	}
	return s.list(due)
}

func (s *damagedStore) ClaimForCleanup(ctx context.Context, itemID string, asOf, until time.Time) (*bankplaid.Connection, error) {
	if s.claim == nil {
		return s.Store.ClaimForCleanup(ctx, itemID, asOf, until)
	}
	return s.claim(itemID)
}

func (s *damagedStore) RefuseAttempt(ctx context.Context, userID *commonpb.UserId, key bankplaid.IdempotencyKey, answer bankplaid.Answer, now time.Time) (*bankplaid.RefusedAttempt, error) {
	if s.refuse == nil {
		return s.Store.RefuseAttempt(ctx, userID, key, answer, now)
	}
	return s.refuse(key)
}

// testWorker_DamagedRecords checks that the worker does nothing about a
// connection on the word of records that do not agree, says so, and goes on
// with the others.
func testWorker_DamagedRecords(t *testing.T, deps serverDeps) {
	t.Run("linked and due", func(t *testing.T) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		live := env.linkBank(u, plaidtest.ItemSpec{})
		connection, err := env.store.GetConnection(env.ctx, live.itemID)
		require.NoError(t, err)
		connection.CleanupDueAt = ptr(env.clock.Now())
		env.worker = env.newWorker(&damagedStore{
			Store: env.store,
			list: func([]*bankplaid.Connection) ([]*bankplaid.Connection, error) {
				return []*bankplaid.Connection{connection}, nil
			},
			claim: func(string) (*bankplaid.Connection, error) { return connection, nil },
		})
		env.tick(1)
		env.requireCleanupsFailed(1)
		require.Zero(t, env.count("RemoveItem"))
		env.requireLive(live.itemID)
		requireLinked(t, env.store, u.id, 1)
	})

	t.Run("pending and answered", func(t *testing.T) {
		env := newServerEnv(t, deps)
		u := env.newUser()
		left := env.abandon(u, plaidtest.ItemSpec{})
		env.worker = env.newWorker(&damagedStore{
			Store: env.store,
			refuse: func(key bankplaid.IdempotencyKey) (*bankplaid.RefusedAttempt, error) {
				return &bankplaid.RefusedAttempt{Attempt: &bankplaid.Attempt{UserID: u.id, Key: key, Answer: bankplaid.AnswerInvalidPublicToken}}, nil
			},
		})
		env.clock.Advance(bankplaid.PendingCleanupDelay)
		for n := range 3 {
			env.tick(1, left.itemID)
			env.requireCleanupsFailed(n + 1)
			env.clock.Advance(cleanupRetry)
		}
		requireState(t, env.store, left.itemID, bankplaid.ConnectionPending)
		require.Zero(t, env.count("RemoveItem"))

		// It is cleaned up once the records agree again.
		env.worker = env.newWorker(env.store)
		env.tick(1, left.itemID)
		env.requireDisconnected(left.itemID)
	})

	t.Run("not all listed", func(t *testing.T) {
		env := newServerEnv(t, deps)
		left := env.leaveOver(env.newUser())
		requireListed(t, env.store, env.clock.Now(), 10, left)
		env.worker = env.newWorker(&damagedStore{
			Store: env.store,
			list:  func(due []*bankplaid.Connection) ([]*bankplaid.Connection, error) { return due, errInjected },
		})
		metrics := env.recordEvents()
		taken, err := env.worker.Process(env.ctx)
		require.ErrorIs(t, err, errInjected)
		require.Equal(t, 1, taken)
		env.requireDisconnected(left)
		require.Equal(t, []map[string]any{cleanupEvent(1, 0, 1)}, metrics.events)
	})
}

// testWorker_Stopped checks that a worker stopped part-way leaves what it
// had not got to as it was.
func testWorker_Stopped(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	stuck := env.leaveUnreadable(cleanupBatch)
	requireListed(t, env.store, env.clock.Now(), 2*cleanupBatch, stuck...)

	// Each claim stops the worker before it goes on, so no other can begin once
	// one has ended, whichever is first.
	ctx, stop := context.WithCancel(env.ctx)
	defer stop()
	for range stuck {
		env.beforeNext("ClaimForCleanup", func(context.Context) error {
			stop()
			return nil
		})
	}
	_, err := env.worker.Process(ctx)
	require.NoError(t, err)
	require.LessOrEqual(t, env.count("ClaimForCleanup"), cleanupAtOnce)
	env.requireLeftOverUnreadable(stuck[cleanupBatch-1])
}

// requireLeftOverUnreadable is requireLeftOver for one of leaveUnreadable's.
func (e *serverEnv) requireLeftOverUnreadable(itemID string) {
	e.t.Helper()
	requireState(e.t, e.store, itemID, bankplaid.ConnectionRemoving)
	connection, err := e.store.GetConnection(e.ctx, itemID)
	require.NoError(e.t, err)
	require.False(e.t, connection.CleanupDueAt.After(e.clock.Now()))
}

// recordedEvents is a metrics provider that keeps the events.
type recordedEvents struct {
	ocp_metrics.Provider
	mu     sync.Mutex
	events []map[string]any
}

func (r *recordedEvents) RecordEvent(name string, attributes map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	event := maps.Clone(attributes)
	event["name"] = name
	r.events = append(r.events, event)
}

// recordEvents has the env's calls from here on record their events.
func (e *serverEnv) recordEvents() *recordedEvents {
	metrics := &recordedEvents{Provider: noop.NewProvider()}
	e.ctx = context.WithValue(e.ctx, ocp_metrics.ProviderContextKey, ocp_metrics.Provider(metrics))
	return metrics
}

func cleanupEvent(count int, maxAge time.Duration, failed int64) map[string]any {
	return map[string]any{
		"name":       "BankConnectionCleanupQueuePollingCheck",
		"count":      count,
		"max_age_ms": maxAge.Milliseconds(),
		"failed":     failed,
	}
}

// testWorker_Metrics checks what a tick reports: how many connections wait,
// how long the first has, and how many could not be cleaned up.
func testWorker_Metrics(t *testing.T, deps serverDeps) {
	env := newServerEnv(t, deps)
	stuck := env.leaveUnreadable(1)
	env.clock.Advance(time.Second)
	left := env.leaveOver(env.newUser())
	env.clock.Advance(time.Minute)

	metrics := env.recordEvents()
	env.tick(2, stuck[0], left)
	env.tick(0)
	env.failNext("GetConnectionsDueForCleanup")
	_, err := env.worker.Process(env.ctx)
	require.ErrorIs(t, err, errInjected)
	require.Equal(t, []map[string]any{
		cleanupEvent(2, time.Minute+time.Second, 1),
		cleanupEvent(0, 0, 0),
		cleanupEvent(0, 0, 1),
	}, metrics.events)
}
