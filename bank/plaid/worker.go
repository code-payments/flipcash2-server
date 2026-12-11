package plaid

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
	ocp_metrics "github.com/code-payments/ocp-server/metrics"
	"github.com/code-payments/ocp-server/metrics/noop"
)

const (
	// cleanupBatchSize is how many connections one tick lists.
	cleanupBatchSize = 32

	// cleanupConcurrency bounds how many are cleaned up at once, and with it
	// the calls one server has open to Plaid for it.
	cleanupConcurrency = 4

	// cleanupTimeout bounds the work on one connection.
	cleanupTimeout = 30 * time.Second

	// cleanupRetryAfter is how long a connection taken on waits to be due
	// again, should it still be there. It is far longer than a tick takes, so
	// another worker is not given the connection meanwhile. Giving up on an
	// attempt makes its connection due at once, though, so one that then fails
	// is tried once more right away, and waits after that.
	cleanupRetryAfter = time.Hour

	// cleanupEventName is the metric event a tick records: count, the
	// connections listed, up to cleanupBatchSize; max_age_ms, how long past its
	// time the one longest due was; and failed, how many of them this worker
	// could not clean up, and one more when they could not all be listed. An age
	// that grows means the workers do not keep up, and failures that keep coming
	// back that something needs looking into, which the log names.
	cleanupEventName = "BankConnectionCleanupQueuePollingCheck"
)

// Worker finishes with the connections left behind (see "Disconnecting" in the
// package comment): it disconnects at Plaid, and then deletes, the ones that are
// being removed and still there, and the ones no CompleteBankLink finished with
// in PendingCleanupDelay, whose attempt it answers INVALID_PUBLIC_TOKEN first.
//
// It decides nothing about a connection that is in use. Only the store says a
// connection is one to remove, in the write that makes it so, which the link of
// a request that finishes at the same moment either beats or loses to. One
// that is due though its record says otherwise, as no write of the store leaves
// it, is left alone and logged.
//
// A connection that cannot be cleaned up is tried again every
// cleanupRetryAfter, for good: its access token is the only way to disconnect
// it, so there is nothing better to do with it. Being taken on moves it behind
// the others, so it does not hold them up.
//
// It implements the OCP worker.Runtime interface, so the parent application
// registers it alongside its other background runtimes and controls the poll
// interval. It is safe to run on every server instance: a connection is taken
// on by one of them, and where two do meet on one, or one meets the server
// disconnecting it, removing it twice is the same as once.
type Worker struct {
	log      *zap.Logger
	store    Store
	tokens   TokenCipher
	plaidAPI plaid.API
	now      func() time.Time
}

// WorkerOption configures a Worker at construction.
type WorkerOption func(*Worker)

// WithWorkerClock sets the clock that says what is due. For tests.
func WithWorkerClock(now func() time.Time) WorkerOption {
	return func(w *Worker) { w.now = now }
}

// NewWorker returns a Worker over the store, cipher and Plaid client the Bank
// server uses.
func NewWorker(log *zap.Logger, store Store, tokens TokenCipher, plaidAPI plaid.API, opts ...WorkerOption) *Worker {
	w := &Worker{log: log, store: store, tokens: tokens, plaidAPI: plaidAPI, now: time.Now}
	for _, opt := range opts {
		opt(w)
	}
	return w
}

// Start satisfies the OCP worker.Runtime interface: it runs a tick every
// interval until ctx is cancelled, whose error it returns. One that took on any
// connection is followed by the next at once, until there is none to take on:
// workers that list the same connections share them out, so few taken on does
// not mean few are waiting.
func (w *Worker) Start(ctx context.Context, interval time.Duration) error {
	for {
		start := time.Now()
		processed, err := w.Process(ctx)
		if err != nil && ctx.Err() == nil {
			w.log.Warn("Failed to list bank connections to clean up", zap.Error(err))
		}
		if processed > 0 && ctx.Err() == nil {
			continue
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval - time.Since(start)):
		}
	}
}

// Process runs one tick, and reports how many connections this worker took on.
// When they could not all be listed it cleans up the ones that were, and returns
// why the others were not.
func (w *Worker) Process(runtimeCtx context.Context) (int, error) {
	metricsProvider, ok := runtimeCtx.Value(ocp_metrics.ProviderContextKey).(ocp_metrics.Provider)
	if !ok || metricsProvider == nil {
		metricsProvider = noop.NewProvider()
	}
	trace := metricsProvider.StartTrace("bank_connection_cleanup_worker")
	defer trace.End()
	ctx := ocp_metrics.NewContext(runtimeCtx, trace)

	now := w.now()
	due, listErr := w.store.GetConnectionsDueForCleanup(ctx, now, cleanupBatchSize)

	var (
		wg            sync.WaitGroup
		taken, failed atomic.Int64
		sem           = make(chan struct{}, cleanupConcurrency)
	)
	if listErr != nil {
		failed.Add(1)
	}
	for _, connection := range due {
		sem <- struct{}{}
		if ctx.Err() != nil {
			break // stopping; what is left is still due
		}
		wg.Go(func() {
			defer func() { <-sem }()
			ctx, cancel := context.WithTimeout(ocp_metrics.NewGoroutineContext(ctx), cleanupTimeout)
			defer cancel()

			log := w.log.With(zap.String("item_id", connection.ItemID), zap.String("user_id", model.UserIDString(connection.UserID)))
			// The listing can be behind, so what is taken on is what counts.
			connection, err := w.store.ClaimForCleanup(ctx, connection.ItemID, now, now.Add(cleanupRetryAfter))
			if errors.Is(err, ErrNotDueForCleanup) {
				return // another worker has it, or it was dealt with
			}
			if err == nil {
				taken.Add(1)
				err = w.cleanUp(ctx, log, connection)
			}
			if err != nil {
				failed.Add(1)
				log.Warn("Failed to clean up a bank connection; it will be tried again", zap.Error(err))
			}
		})
	}
	wg.Wait()

	var maxAge time.Duration
	if len(due) > 0 {
		maxAge = now.Sub(*due[0].CleanupDueAt)
	}
	ocp_metrics.RecordEvent(runtimeCtx, cleanupEventName, map[string]any{
		"count":      len(due),
		"max_age_ms": maxAge.Milliseconds(),
		"failed":     failed.Load(),
	})
	return int(taken.Load()), listErr
}

// cleanUp disconnects a connection this worker has taken on, and deletes it.
// One that a request finishes with meanwhile is left to it.
func (w *Worker) cleanUp(ctx context.Context, log *zap.Logger, connection *Connection) error {
	if connection.State == ConnectionPending {
		refused, err := w.store.RefuseAttempt(ctx, connection.UserID, connection.Attempt, AnswerInvalidPublicToken, w.now())
		if err != nil {
			return fmt.Errorf("giving up on bank link attempt: %w", err)
		}
		if refused.Removing == nil {
			return w.requireFinished(ctx, connection.ItemID)
		}
		connection = refused.Removing
	}
	if connection.State != ConnectionRemoving {
		return fmt.Errorf("bank connection is due for cleanup and %s", connection.State)
	}
	if err := removeAtPlaid(ctx, w.tokens, w.plaidAPI, connection); err != nil {
		return err
	}
	if err := w.store.DeleteConnection(ctx, connection.ItemID); err != nil {
		return fmt.Errorf("deleting bank connection gone at plaid: %w", err)
	}
	log.Info("Disconnected a bank connection left behind")
	return nil
}

// requireFinished is nil when a connection whose attempt turned out to be
// answered is out of the attempt's hands, and an error when it is pending still:
// then the attempt's record was lost, or does not name it. The records do not
// say what became of the connection, so it is not removed.
func (w *Worker) requireFinished(ctx context.Context, itemID string) error {
	connection, err := w.store.GetConnection(ctx, itemID)
	if errors.Is(err, ErrConnectionNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if connection.State == ConnectionPending {
		return errors.New("bank connection is pending, and its attempt is answered without it")
	}
	return nil
}
