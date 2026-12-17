package plaid

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"time"

	"go.uber.org/zap"

	"github.com/code-payments/flipcash2-server/model"
	"github.com/code-payments/flipcash2-server/plaid"
)

const (
	// webhookTimeout bounds the work on one webhook. Plaid takes a webhook not
	// answered within 10 seconds for one to send again.
	webhookTimeout = 8 * time.Second

	// webhookRetryAfter is when Plaid is asked to send a webhook again whose key
	// strangers have kept it from being asked for. Left to itself Plaid tries
	// some 7 times in its 24 hours, all of which could lose out to them.
	webhookRetryAfter = 30 * time.Second

	// maxWebhookBytes bounds the body of a webhook. Those about a link are well
	// under a kilobyte.
	maxWebhookBytes = 64 << 10

	// disconnectNotice is how long before it disconnects a link Plaid says so,
	// for an announcement that does not say when.
	disconnectNotice = 7 * 24 * time.Hour
)

// AnnounceDisconnect records on l that Plaid will disconnect the connection
// itemID at at, in place of what it announced before, and reports whether that
// changed l. It does not when l runs on another connection.
//
// Like ClearDisconnect it is the one place this is decided, for every Store.
// Version is the store's to move.
func (l *BankLink) AnnounceDisconnect(itemID string, at time.Time) bool {
	if l.ItemID != itemID || l.DisconnectsAt != nil && l.DisconnectsAt.Equal(at) {
		return false
	}
	l.DisconnectsAt = &at
	return true
}

// ClearDisconnect forgets that Plaid announced it will disconnect itemID, and
// reports whether that changed l.
func (l *BankLink) ClearDisconnect(itemID string) bool {
	if l.ItemID != itemID || l.DisconnectsAt == nil {
		return false
	}
	l.DisconnectsAt = nil
	return true
}

// WebhookHandler is the endpoint Plaid sends its webhooks to (see "Plaid's
// webhooks" and "Wiring" in the package comment). It is called by anyone, and
// authenticates each request by Plaid's signature.
//
// What it answers is for Plaid's rules on sending again: a 503 is tried again for
// up to 24 hours, ever less often, a 429 when Retry-After says, and any other 4xx
// is final.
func (s *Server) WebhookHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		code := s.receiveWebhook(w, r)
		if code == http.StatusOK {
			return
		}
		switch code {
		case http.StatusMethodNotAllowed:
			w.Header().Set("Allow", http.MethodPost)
		case http.StatusTooManyRequests:
			w.Header().Set("Retry-After", strconv.Itoa(int(webhookRetryAfter.Seconds())))
		}
		http.Error(w, http.StatusText(code), code)
	})
}

// receiveWebhook verifies a webhook, handles it, and returns the status to
// answer. Nothing of one that is not verified is logged but why, and nothing at
// all when it has no signature, as whatever scans the internet sends.
func (s *Server) receiveWebhook(w http.ResponseWriter, r *http.Request) int {
	if r.Method != http.MethodPost {
		return http.StatusMethodNotAllowed
	}
	signature := r.Header.Get(plaid.WebhookVerificationHeader)
	if signature == "" {
		return http.StatusUnauthorized
	}
	ctx, cancel := context.WithTimeout(r.Context(), webhookTimeout)
	defer cancel()

	// ctx does not end a read of the body, so one sent a byte at a time would
	// hold its connection for as long as the sender likes. Every server of
	// net/http's can set the deadline; one that cannot is left to its own.
	_ = http.NewResponseController(w).SetReadDeadline(time.Now().Add(webhookTimeout))
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxWebhookBytes))
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return http.StatusRequestEntityTooLarge
	} else if err != nil {
		return http.StatusServiceUnavailable
	}

	signedAt, err := s.webhooks.Verify(ctx, signature, body)
	if errors.Is(err, plaid.ErrWebhookNotVerified) {
		s.log.Info("Refused a plaid webhook", zap.Error(err))
		return http.StatusUnauthorized
	} else if err != nil {
		s.log.Info("Could not verify a plaid webhook", zap.Error(err))
		if errors.Is(err, plaid.ErrWebhookKeysLimited) {
			return http.StatusTooManyRequests
		}
		return http.StatusServiceUnavailable
	}

	webhook, err := plaid.ParseWebhook(body)
	if err != nil {
		// Plaid's, and no better when sent again.
		s.log.Warn("Did not understand a plaid webhook", zap.Error(err))
		return http.StatusOK
	}
	log := s.log.With(zap.String("webhook_type", webhook.Type), zap.String("webhook_code", webhook.Code), zap.String("item_id", webhook.ItemID))
	if err := s.handleWebhook(ctx, log, webhook, signedAt); err != nil {
		log.Warn("Failed to handle a plaid webhook", zap.Error(err))
		return http.StatusServiceUnavailable
	}
	return http.StatusOK
}

// handlesWebhook reports whether a webhook is one anything is done about. Plaid
// sends others, and adds to them without notice.
func handlesWebhook(webhook *plaid.Webhook) bool {
	switch webhook.Type {
	case plaid.WebhookTypeItem:
		switch webhook.Code {
		case plaid.WebhookCodeError, plaid.WebhookCodeLoginRepaired, plaid.WebhookCodeConsentUpdated,
			plaid.WebhookCodeUserPermissionRevoked, plaid.WebhookCodeUserAccountRevoked, plaid.WebhookCodePendingDisconnect:
			return true
		}
	case plaid.WebhookTypeAuth:
		return webhook.Code == plaid.WebhookCodeDefaultUpdate
	}
	return false
}

// handleWebhook does what a webhook Plaid signed at signedAt asks for. An error
// says to have Plaid send it again.
func (s *Server) handleWebhook(ctx context.Context, log *zap.Logger, webhook *plaid.Webhook, signedAt time.Time) error {
	if !handlesWebhook(webhook) {
		return nil
	}
	link, err := s.linkOn(ctx, webhook.ItemID)
	if errors.Is(err, ErrLinkNotFound) {
		log.Info("Ignored a plaid webhook about a connection no bank link runs on")
		return nil
	} else if err != nil {
		return err
	}
	log = log.With(zap.String("user_id", model.UserIDString(link.UserID)), zap.Stringer("bank_link_id", link.ID))

	switch webhook.Code {
	case plaid.WebhookCodePendingDisconnect:
		err = s.disconnectAnnounced(ctx, link, webhook, signedAt)
	case plaid.WebhookCodeDefaultUpdate:
		// Nothing here uses the numbers (see "Not built" in the package
		// comment).
		log.Warn("The numbers of a linked bank account changed")
	default:
		err = s.changeAnnounced(ctx, log, link, webhook)
	}
	if errors.Is(err, ErrLinkNotFound) {
		// Gone at Plaid, or removed by the user meanwhile.
		return nil
	} else if err != nil {
		return err
	}
	log.Info("Handled a plaid webhook")
	return nil
}

// linkOn returns the link that runs on a connection, or ErrLinkNotFound. Others
// who use Plaid can have it send webhooks about connections of their own, so
// one not known here is nothing odd.
func (s *Server) linkOn(ctx context.Context, itemID string) (*BankLink, error) {
	if itemID == "" {
		return nil, ErrLinkNotFound
	}
	connection, err := s.store.GetConnection(ctx, itemID)
	if errors.Is(err, ErrConnectionNotFound) {
		return nil, ErrLinkNotFound
	} else if err != nil {
		return nil, fmt.Errorf("getting bank connection: %w", err)
	}
	links, err := s.store.GetLinks(ctx, connection.UserID)
	if err != nil {
		return nil, fmt.Errorf("getting bank links: %w", err)
	}
	i := slices.IndexFunc(links, func(l *BankLink) bool { return l.ItemID == itemID })
	if i < 0 {
		return nil, ErrLinkNotFound
	}
	return links[i], nil
}

// changeAnnounced reads a link Plaid says something changed about, however
// recently it was read.
func (s *Server) changeAnnounced(ctx context.Context, log *zap.Logger, link *BankLink, webhook *plaid.Webhook) error {
	read, err := s.readForWebhook(ctx, link)
	if err != nil {
		return err
	}
	if webhook.Code == plaid.WebhookCodeUserAccountRevoked && read.ItemError == nil &&
		slices.ContainsFunc(read.Accounts, func(a *BankAccount) bool { return a.PlaidAccountID == webhook.AccountID }) {
		log.Warn("Plaid still returns an account it said the user withdrew access to")
	}
	return nil
}

// readForWebhook reads a link from Plaid, and fails when Plaid gives no answer
// about it.
func (s *Server) readForWebhook(ctx context.Context, link *BankLink) (*BankLink, error) {
	reading, err := s.links.readLink(ctx, link)
	if err != nil {
		return nil, err
	}
	if reading.noAnswer != nil {
		return nil, fmt.Errorf("plaid gave no answer about the bank link: %w", reading.noAnswer)
	}
	return reading.link, nil
}

// disconnectAnnounced records when Plaid will disconnect a link, which no read
// tells. When it is because the user's consent ends, a read does tell, and goes
// on telling when the user moves it, so the link is read instead.
func (s *Server) disconnectAnnounced(ctx context.Context, link *BankLink, webhook *plaid.Webhook, signedAt time.Time) error {
	if webhook.Reason == plaid.DisconnectReasonConsent {
		_, err := s.readForWebhook(ctx, link)
		return err
	}

	at := webhook.DisconnectTime
	if at == nil {
		// The time worked out instead moves each time Plaid sends the same
		// webhook again, so it must not put off one held that is still ahead.
		if link.DisconnectsAt != nil && link.DisconnectsAt.After(s.now()) {
			return nil
		}
		expected := signedAt.Add(disconnectNotice)
		at = &expected
	}
	if _, _, err := s.store.RecordDisconnect(ctx, link.UserID, link.ID, webhook.ItemID, *at); err != nil {
		return fmt.Errorf("recording disconnect of bank link: %w", err)
	}
	return nil
}
