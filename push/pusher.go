package push

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"firebase.google.com/go/v4/messaging"
	"github.com/google/uuid"
	"github.com/mr-tron/base58"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	pushpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/push/v1"

	ocp_metrics "github.com/code-payments/ocp-server/metrics"
)

const (
	// maxBatchSize is FCM's limit on messages per SendEach call.
	maxBatchSize = 500

	// maxConcurrentBatches bounds how many SendEach calls are in flight at once
	// for a single push. Each call already fans out over the SDK's own worker
	// pool, so a few in parallel is enough to keep a large group from
	// serializing on batch boundaries without multiplying connections.
	maxConcurrentBatches = 4

	// invalidTokenCleanupTimeout bounds the detached delete of tokens FCM
	// reported as unregistered.
	invalidTokenCleanupTimeout = 10 * time.Second
)

// BadgeCounts maps a user (keyed by string(userID.Value)) to the app-icon badge
// to display alongside a push. A user absent from the map gets no badge.
type BadgeCounts map[string]uint64

// BadgeResolver produces the badge count to display for each of the given
// users. A pusher invokes it with only the users who own at least one iOS
// device — APNs is the only platform with a server-settable numeric badge —
// so any per-user work behind it (e.g. bumping a stored count) is skipped for
// users who could never display the result.
//
// A resolver may return a partial map alongside an error: the counts it did
// produce are still carried on the push, and the error is reported after the
// push is sent.
type BadgeResolver func(ctx context.Context, users []*commonpb.UserId) (BadgeCounts, error)

type Pusher interface {
	// SendPushes sends the same notification to every device of the given users.
	SendPushes(ctx context.Context, title, body string, customPayload *pushpb.Payload, users ...*commonpb.UserId) error

	// SendPushesWithBadges is SendPushes with a per-user app-icon badge carried
	// on the notification itself, resolved on demand for the recipients whose
	// devices can display one (see BadgeResolver).
	SendPushesWithBadges(ctx context.Context, title, body string, customPayload *pushpb.Payload, resolveBadges BadgeResolver, users ...*commonpb.UserId) error
}

type NoOpPusher struct{}

func (n *NoOpPusher) SendPushes(_ context.Context, _, _ string, _ *pushpb.Payload, _ ...*commonpb.UserId) error {
	return nil
}

func (n *NoOpPusher) SendPushesWithBadges(_ context.Context, _, _ string, _ *pushpb.Payload, _ BadgeResolver, _ ...*commonpb.UserId) error {
	return nil
}

func NewNoOpPusher() Pusher {
	return &NoOpPusher{}
}

type FCMPusher struct {
	log    *zap.Logger
	tokens TokenStore
	client FCMClient
}

// FCMClient is the subset of *messaging.Client the pusher depends on. SendEach
// takes one fully independent message per device, which is what lets each
// recipient carry its own badge; the SDK fans it out one request per message
// over a worker pool, exactly as it does for a multicast.
type FCMClient interface {
	SendEach(ctx context.Context, messages []*messaging.Message) (*messaging.BatchResponse, error)
}

func NewFCMPusher(log *zap.Logger, tokens TokenStore, client FCMClient) *FCMPusher {
	return &FCMPusher{
		log:    log,
		tokens: tokens,
		client: client,
	}
}

func (p *FCMPusher) SendPushes(ctx context.Context, title, body string, customPayload *pushpb.Payload, users ...*commonpb.UserId) error {
	return p.SendPushesWithBadges(ctx, title, body, customPayload, nil, users...)
}

func (p *FCMPusher) SendPushesWithBadges(ctx context.Context, title, body string, customPayload *pushpb.Payload, resolveBadges BadgeResolver, users ...*commonpb.UserId) error {
	if len(users) == 0 {
		return nil
	}

	pushTokens, err := p.getTokenList(ctx, users)
	if err != nil {
		return err
	}

	// A push flagged as muted (see ChatRecipients) is never delivered to an
	// iOS device: the iOS client has no way to suppress an alert once APNs has
	// it, so the flag would still surface a notification for a chat the user
	// asked to hear nothing from. Android delivers it as data the client keeps
	// quiet, so only APNs tokens are dropped.
	if customPayload.GetChatMetadata().GetMuted() {
		pushTokens = withoutTokenType(pushTokens, pushpb.TokenType_FCM_APNS)
	}

	if len(pushTokens) == 0 {
		p.log.Debug("Dropping push, no tokens for users", zap.Int("num_users", len(users)))
		return nil
	}

	if customPayload == nil {
		customPayload = &pushpb.Payload{}
	}

	// The payload is checked and encoded before any badge is resolved, so an
	// invalid push fails without bumping anyone's count.
	err = customPayload.Validate()
	if err != nil {
		return err
	}

	customDataAndroid, err := customPushData(title, body, customPayload)
	if err != nil {
		return err
	}
	customDataApns := apnsCustomData(customDataAndroid)

	// The alert, category, thread, and custom data are identical for every
	// device. Only the badge varies, so each message gets its own Aps while the
	// read-only pieces are shared.
	android := &messaging.AndroidConfig{
		Priority: androidPriority(customPayload),
		Data:     customDataAndroid,
	}
	newMessage := func(pushToken Token, badges BadgeCounts) *messaging.Message {
		var badge *int
		if count, ok := badges[string(pushToken.UserID.Value)]; ok {
			b := int(count)
			badge = &b
		}
		return &messaging.Message{
			Token:   pushToken.Token,
			Android: android,
			APNS: &messaging.APNSConfig{
				Payload: &messaging.APNSPayload{Aps: newAps(title, body, customPayload, customDataApns, badge)},
			},
		}
	}
	newMessages := func(pushTokens []Token, badges BadgeCounts) []*messaging.Message {
		messages := make([]*messaging.Message, len(pushTokens))
		for i, pushToken := range pushTokens {
			messages[i] = newMessage(pushToken, badges)
		}
		return messages
	}

	// One bound on in-flight SendEach calls for the whole push, shared by the
	// sends below when the push is split.
	sem := make(chan struct{}, maxConcurrentBatches)

	// Badges are resolved for iOS users only, and only once the token list is in
	// hand: the same read that addresses the push decides who can display one,
	// so the resolver's per-user work is never spent on an Android-only user.
	var iosUsers []*commonpb.UserId
	if resolveBadges != nil {
		iosUsers = usersWithTokenType(users, pushTokens, pushpb.TokenType_FCM_APNS)
	}
	if len(iosUsers) == 0 {
		return p.sendInBatches(ctx, sem, newMessages(pushTokens, nil), pushTokens)
	}

	// Only an APNs device displays a badge, so only APNs devices wait for the
	// resolver: every other device is sent to while the badges are resolved,
	// rather than behind a per-user write it has no use for.
	apnsTokens, otherTokens := splitByTokenType(pushTokens, pushpb.TokenType_FCM_APNS)

	var (
		otherErr error
		others   sync.WaitGroup
	)
	if len(otherTokens) > 0 {
		others.Go(func() {
			otherErr = p.sendInBatches(ocp_metrics.NewGoroutineContext(ctx), sem, newMessages(otherTokens, nil), otherTokens)
		})
	}

	// A resolver failure costs the badges, not the push — the alerts still go
	// out, and the error is reported once they have.
	badges, badgeErr := resolveBadges(ctx, iosUsers)
	apnsErr := p.sendInBatches(ctx, sem, newMessages(apnsTokens, badges), apnsTokens)

	others.Wait()
	return errors.Join(otherErr, apnsErr, badgeErr)
}

// androidPriority is the FCM priority an Android device receives a push at.
// Every push reaches Android as data the client renders itself, and a push
// for a muted chat is one the client keeps quiet. FCM deprioritizes an app
// whose high-priority messages show the user nothing, which would delay the
// alerts that do, so a muted push goes at normal priority and arrives
// whenever the device next wakes, which is soon enough for a push nobody sees.
func androidPriority(customPayload *pushpb.Payload) string {
	if customPayload.GetChatMetadata().GetMuted() {
		return "normal"
	}
	return "high"
}

// customPushData is the data every device of a push receives: the rendered
// title and body, the encoded payload, and a deep link when the payload
// navigates somewhere. Android delivers it as the message's data; APNs
// carries a copy in the aps dictionary beside the alert (see apnsCustomData).
func customPushData(title, body string, customPayload *pushpb.Payload) (map[string]string, error) {
	marshalledCustomPayload, err := proto.Marshal(customPayload)
	if err != nil {
		return nil, err
	}
	encodedCustomPayload := base64.StdEncoding.EncodeToString(marshalledCustomPayload)

	data := map[string]string{
		"push_notification_title": title,
		"push_notification_body":  body,
		"flipcash_payload":        encodedCustomPayload,
	}
	if customPayload.Navigation != nil {
		var targetUrl string
		switch typed := customPayload.Navigation.Type.(type) {
		case *pushpb.Navigation_CurrencyInfo:
			targetUrl = fmt.Sprintf("https://app.flipcash.com/token/%s", base58.Encode(typed.CurrencyInfo.Value))
		case *pushpb.Navigation_ChatId:
			targetUrl = fmt.Sprintf("https://app.flipcash.com/chat/%s", chatIDPathSegment(typed.ChatId))
		case *pushpb.Navigation_ChatContactPhoneNumber:
			targetUrl = fmt.Sprintf("https://app.flipcash.com/chat/%s", strings.Replace(typed.ChatContactPhoneNumber.Value, "+", "%2B", 1))
		}
		if len(targetUrl) > 0 {
			data["target_url"] = targetUrl
		}
	}
	return data, nil
}

// apnsCustomData is customPushData in the form the APNs payload carries it.
func apnsCustomData(data map[string]string) map[string]any {
	custom := make(map[string]any, len(data))
	for k, v := range data {
		custom[k] = v
	}
	return custom
}

// newAps builds one device's aps dictionary: the alert, category, thread and
// custom data every device shares, and badge, which is nil for a device that
// displays none.
func newAps(title, body string, customPayload *pushpb.Payload, customData map[string]any, badge *int) *messaging.Aps {
	hasSubstitutions := len(customPayload.TitleSubstitutions) > 0 || len(customPayload.BodySubstitutions) > 0
	return &messaging.Aps{
		Alert: &messaging.ApsAlert{
			Title: title,
			Body:  body,
		},
		Category:       customPayload.Category.String(),
		ThreadID:       customPayload.GroupKey,
		MutableContent: hasSubstitutions || customPayload.ChatMetadata != nil,
		CustomData:     customData,
		Badge:          badge,
	}
}

// measuredBadge is the badge a payload is measured with (see payloadSize).
// The badge is the one part of a push that varies by device, so it is
// measured at a width no real count reaches.
const measuredBadge = math.MaxInt32

// payloadSize reports how many bytes a push occupies against the providers'
// payload limits, on whichever platform it is larger. FCM counts an Android
// message's data keys and values. APNs counts the payload's JSON, which
// carries the same data beside the alert, so the title and body count twice
// on iOS and it is usually the larger. It encodes the push exactly as
// SendPushesWithBadges does, badge aside (see measuredBadge).
func payloadSize(title, body string, customPayload *pushpb.Payload) (int, error) {
	data, err := customPushData(title, body, customPayload)
	if err != nil {
		return 0, err
	}
	var android int
	for k, v := range data {
		android += len(k) + len(v)
	}

	badge := measuredBadge
	apns, err := json.Marshal(&messaging.APNSPayload{Aps: newAps(title, body, customPayload, apnsCustomData(data), &badge)})
	if err != nil {
		return 0, err
	}
	return max(android, len(apns)), nil
}

// sendInBatches sends messages to FCM in batches of at most maxBatchSize,
// with at most cap(sem) SendEach calls in flight at a time across every
// sendInBatches sharing sem. Batches are independent: one failing costs only
// its own devices, and its error is joined with the rest. pushTokens must be
// positionally aligned with messages.
func (p *FCMPusher) sendInBatches(ctx context.Context, sem chan struct{}, messages []*messaging.Message, pushTokens []Token) error {
	var (
		mu            sync.Mutex
		errs          error
		invalidTokens []Token
		wg            sync.WaitGroup
	)
	for start := 0; start < len(messages); start += maxBatchSize {
		end := min(start+maxBatchSize, len(messages))
		batch, batchTokens := messages[start:end], pushTokens[start:end]

		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			response, err := p.client.SendEach(ocp_metrics.NewGoroutineContext(ctx), batch)

			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = errors.Join(errs, err)
				return
			}
			if response == nil {
				p.log.Debug("No response from FCM")
				return
			}
			p.log.Debug("Send pushes", zap.Int("success", response.SuccessCount), zap.Int("failed", response.FailureCount))
			if response.FailureCount > 0 {
				invalidTokens = append(invalidTokens, p.processResponse(response, batchTokens)...)
			}
		}()
	}
	wg.Wait()

	// Tokens FCM reports as unregistered are gone for good, so drop them in one
	// batched delete, each from the row this send read it from and only while
	// that row still holds it (see TokenStore.DeleteTokens): a device that
	// re-registered meanwhile keeps its new token. The cleanup is detached from
	// the send — it must not delay the caller and must survive the caller's
	// context ending — but bounded, so a stalled store can't hold a goroutine
	// forever.
	if len(invalidTokens) > 0 {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), invalidTokenCleanupTimeout)
			defer cancel()

			if err := p.tokens.DeleteTokens(ctx, invalidTokens...); err != nil {
				p.log.Warn("Failed to remove invalid tokens", zap.Error(err), zap.Int("count", len(invalidTokens)))
				return
			}
			p.log.Debug("Removed invalid tokens", zap.Int("count", len(invalidTokens)))
		}()
	}

	return errs
}

// usersWithTokenType returns the subset of users, in their given order, that
// own at least one token of the given type.
func usersWithTokenType(users []*commonpb.UserId, pushTokens []Token, tokenType pushpb.TokenType) []*commonpb.UserId {
	hasType := make(map[string]struct{})
	for _, token := range pushTokens {
		if token.Type == tokenType && token.UserID != nil {
			hasType[string(token.UserID.Value)] = struct{}{}
		}
	}

	var matched []*commonpb.UserId
	for _, user := range users {
		if _, ok := hasType[string(user.Value)]; ok {
			matched = append(matched, user)
		}
	}
	return matched
}

// chatIDPathSegment renders a chat ID for the target URL's path. A group chat's
// 16-byte ID is UUID-shaped (see chat.MustDeriveGroupChatID) and is rendered
// as a UUID string, which is how the app addresses a group; a DM's 32-byte
// digest keeps the legacy URL-safe base64 form.
func chatIDPathSegment(chatID *commonpb.ChatId) string {
	if id, err := uuid.FromBytes(chatID.GetValue()); err == nil {
		return id.String()
	}
	return base64.URLEncoding.EncodeToString(chatID.GetValue())
}

// splitByTokenType partitions pushTokens, each part in their given order, into
// the tokens of the given type and every other token.
func splitByTokenType(pushTokens []Token, tokenType pushpb.TokenType) (matched, others []Token) {
	for _, token := range pushTokens {
		if token.Type == tokenType {
			matched = append(matched, token)
		} else {
			others = append(others, token)
		}
	}
	return matched, others
}

// withoutTokenType returns pushTokens, in their given order, less every token
// of the given type.
func withoutTokenType(pushTokens []Token, tokenType pushpb.TokenType) []Token {
	kept := make([]Token, 0, len(pushTokens))
	for _, token := range pushTokens {
		if token.Type != tokenType {
			kept = append(kept, token)
		}
	}
	return kept
}

// processResponse logs per-message failures and returns the tokens FCM
// reported as unregistered, for the caller to delete. Responses are
// positionally aligned with the messages sent, and therefore with pushTokens.
func (p *FCMPusher) processResponse(response *messaging.BatchResponse, pushTokens []Token) []Token {
	var invalidTokens []Token

	for i, resp := range response.Responses {
		if resp.Success {
			continue
		}

		if messaging.IsUnregistered(resp.Error) {
			invalidTokens = append(invalidTokens, pushTokens[i])
		} else {
			p.log.Warn("Failed to send push notification",
				zap.Error(resp.Error),
				zap.String("token", pushTokens[i].Token),
			)
		}
	}

	return invalidTokens
}

func (p *FCMPusher) getTokenList(ctx context.Context, users []*commonpb.UserId) ([]Token, error) {
	allPushTokens, err := p.tokens.GetTokensBatch(ctx, users...)
	if err != nil {
		return nil, err
	}
	return allPushTokens, nil
}
