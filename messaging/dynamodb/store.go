package dynamodb

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"

	"github.com/code-payments/flipcash2-server/chat"
	"github.com/code-payments/flipcash2-server/database"
	"github.com/code-payments/flipcash2-server/messaging"
)

// The messaging store spans six tables:
//
//	messages           pk = "chat#<id>", sk in { "#counter", "msg#<padded seq>",
//	                   "evt#<padded event_seq>" }, plus one idempotency marker
//	                   per sent message under its own partition,
//	                   pk = "cmid#<chat id>#<client id>", sk = "#marker". All of
//	                   a chat's messages, its event log and its sequence counter
//	                   share one partition, and a send is one transaction over
//	                   that partition and its messages' markers — of one message
//	                   or a batch (PutMessages: the counter moves once by the
//	                   whole batch, every message's row and marker ride the same
//	                   transaction beside one event-log row for the batch, and
//	                   that is what bounds messaging.MaxMessagesPerPut). The
//	                   markers are kept out of the chat's partition because
//	                   every send writes one per
//	                   message and a partition's write throughput is the chat's
//	                   ceiling: each marker is its own partition key, so they
//	                   spread across the table rather than landing on any one
//	                   partition (a chat-keyed marker partition would only move
//	                   the hot spot). The marker's sk carries nothing — the pk
//	                   names it — and no chat-partition query can reach it. The
//	                   #counter row holds last_seq (message-ID head) and
//	                   last_event_seq (event-log head). Each
//	                   msg# row is a message's current materialized state (read by ID
//	                   for history) and carries its current event_seq — the client's
//	                   optimistic-concurrency token. Each evt# row is an
//	                   append-only event-log entry — a thin descriptor (message_id,
//	                   type, ts), not a copy of the message; a batch's sends share
//	                   one row covering their run of event_seqs, keyed by its last
//	                   and carrying its first (first_event_seq, see runItem) —
//	                   read as a
//	                   strongly-consistent, gapless, event-ordered range and joined to
//	                   the messages' current state for delta catch-up (see
//	                   GetEventDelta). Unlike a GSI this range can be read consistently
//	                   and never has transient holes, so a catch-up cursor can't skip an
//	                   event. While every event is a new message, event_seq is the
//	                   message's own seq and last_event_seq mirrors last_seq; the two
//	                   heads (and event_seq vs seq) diverge once edits and deletes
//	                   append events without minting a seq.
//
//	message_pointers   pk = "chat#<id>". Pointers are kept out of the messages
//	                   partition so heavy receipt writes don't contend with the
//	                   send path (they share nothing transactional with messages).
//	                   The item shape depends on the chat type. The feed hydrates
//	                   pointers with a keyed batch read that is billed per item
//	                   however small, so fewer items per chat is a cheaper page:
//
//	                   A group keeps sk = "ptr#<user>", one item per (chat,
//	                   member) carrying every stored pointer type as its own
//	                   attribute pair (<type>_value, <type>_ts; see
//	                   memberPointerAttrs). A roster is mutable and unbounded,
//	                   so the item stays per member.
//
//	                   A DM keeps sk = "#ptrs", a single item for the chat
//	                   carrying both members' pointers, each (member, type) as
//	                   its own attribute pair: the group item's attribute names
//	                   with the member appended (delivered_value#<user hex>,
//	                   delivered_ts#<user hex>, read_value#<user hex>,
//	                   read_ts#<user hex>; see dmPointerAttrs), so both layouts
//	                   read as one scheme. A DM's membership is exactly two and
//	                   immutable, so one item per chat halves the feed's pointer
//	                   read with no growth risk. Every write names only its own
//	                   pair and conditions only on it, so the two members never
//	                   interfere: DynamoDB serializes writes per item, and a
//	                   member's write leaves the peer's attributes untouched
//	                   whether it applies or not.
//
//	                   A READ pointer's attributes add, in both layouts, the
//	                   unread_seq of the message at its value and the value
//	                   that unread_seq was recorded for (read_unread_seq and
//	                   read_unread_seq_for, with #<user hex> on a DM's item).
//	                   A READ advance writes all four in its one conditional
//	                   update, and a read reports the unread_seq only while
//	                   the recorded value is the pointer's current one (see
//	                   pointerUnreadSeq). Both are absent on pointers last
//	                   advanced before they were written, and never
//	                   backfilled. The table has no index, so neither
//	                   attribute projects anywhere.
//
//	message_reactions  pk = "chat#<id>", sk in { "agg#<padded seq>#<emoji hex>",
//	                   "meta#<padded seq>" }. The aggregates. One agg# row per
//	                   (message, emoji) holds the reactor count, the emoji's
//	                   version, its boost total in micro-USD (boost_micros) and
//	                   how many of its reactors have boosted (booster_count),
//	                   and a bounded sample of its reactors in list order
//	                   (messaging.ReactorLess: boosters by total, then the most
//	                   recent). One meta# row per reacted message holds the message's
//	                   own reaction state, today the count of emoji currently
//	                   active on it, for the type cap. Aggregates are keyed by
//	                   chat so that a page of messages' summaries is one
//	                   sort-key range query (see reactionsForSeqRange), the
//	                   read every history page pays.
//
//	message_reactors   pk = "chat#<id>#<padded seq>", sk = "user#<user hex>#<emoji
//	                   hex>". One row per current reaction, keyed by message so
//	                   that the by_version LSI can be queried with a
//	                   strongly consistent read (a GSI never can), and so that
//	                   the item-collection size cap an LSI imposes applies per
//	                   message rather than per chat. Each row sits in exactly
//	                   one of two indexes: a plain row carries emoji_version
//	                   and is in the by_version LSI; a boosted row carries
//	                   emoji_boost (emoji, total paid, version) instead, with
//	                   its version moved to reactor_version and its total in
//	                   boost_micros, and is in the sparse by_boost GSI, which
//	                   orders one emoji's boosters most money first as a key
//	                   range (see gsiByBoost). A row is deleted, not
//	                   tombstoned, when the reaction is removed: no reader
//	                   follows a reactor row's transitions, so there is nothing
//	                   for a tombstone to remember (contrast group_members). A
//	                   boosted row is never deleted: the reaction cannot be
//	                   removed (messaging.ErrReactionBoosted).
//
//	message_reaction_boosts  pk = "chat#<id>#<padded seq>", sk = "boost#<intent
//	                   hex>", user_id, emoji, boost_micros, amount, ts, version,
//	                   emoji_version. The ledger: one row per boost payment,
//	                   keyed like the reactor rows and sorted by the intent
//	                   that paid, so the conditional put of a row in the
//	                   boost's transaction is its replay guard. The
//	                   by_emoji_version LSI orders one emoji's boosts on a
//	                   message in reaction order, for a history read not built
//	                   yet (see AddBoost).
//
//	message_self_reactions  pk = "chat#<id>#<user hex>", sk = "<padded seq>#<emoji
//	                   hex>", version, reacted_ts, boost_micros (when boosted).
//	                   A group's reactions keyed by viewer: one row per current
//	                   reaction, written and deleted in the reactor row's
//	                   transaction, carrying the version that added it, when,
//	                   and the viewer's boost total — the viewer's own reactor row,
//	                   so the overlay can hand back their full Reactor entry
//	                   even once the sample has evicted them. A viewer's
//	                   reactions across a page of messages
//	                   — the self_reactor overlay on a summary read — are
//	                   one strongly consistent sort-key range on the viewer's
//	                   own partition, billed by what the viewer reacted rather
//	                   than a key probe per aggregate on the page. It is its
//	                   own table so that this per-reaction write lands on the
//	                   viewer's partition, not the chat partition that already
//	                   takes every aggregate write in the chat. A DM writes no
//	                   row here: its two members can never outgrow an emoji's
//	                   sample, so its overlay is answered from the aggregate
//	                   (see messaging.Server.applySelfReactions) and a row
//	                   would be a transactional write nothing reads.
//
//	                   The design follows the group_members roster summary. The
//	                   agg# row is the emoji's "#meta": every add or remove is
//	                   one transaction that writes the reactor row and
//	                   compare-and-sets the aggregate to the exact next state the
//	                   writer computed (count, version + 1, sample), conditioned
//	                   on the version it read. The writer therefore knows the
//	                   outcome with no read afterward, the sample's eviction and
//	                   the type cap are exact rather than best-effort, and a lost
//	                   race hands back the current row for a read-free retry. The
//	                   reactor row is stamped with the version that added it,
//	                   which is what the LSI orders by: unique per transition
//	                   within an emoji, so the order is total, the paging cursor
//	                   is the version (with the reactor's boost total before
//	                   it, see messaging.ReactorCursor), and no wall clock is
//	                   involved. A boost is the same transaction with the
//	                   ledger row added (see AddBoost).
const (
	skCounter   = "#counter"
	msgPrefix   = "msg#"
	evtPrefix   = "evt#"
	cmidPrefix  = "cmid#"
	skMarker    = "#marker"
	seqPadWidth = 20

	// cmidTTL is how long a cmid idempotency marker is retained before DynamoDB
	// TTL reaps it (reaping lags, and a marker is never filtered on expiry when
	// read, so it is honoured at least this long). For that long a sender's
	// retry replays their message, and a send by anyone else carrying the ID
	// is refused (messaging.ErrClientMessageIDTaken); past it the ID is
	// forgotten, and a send carrying it writes a new message. It is a promise
	// to clients, not a tuning knob: messagingpb.ClientMessageId documents
	// recognition for at least 30 days after a send, so it must be at least
	// that. It must also be at least poll.SendRetryWindow: a poll is sent once,
	// and the retries of its one send that poll.PrepareSend lets through rely
	// on the marker to replay the message rather than write a second. Both
	// floors are pinned by TestCmidTTL.
	//
	// It runs from the store's own clock, read by the attempt that writes the
	// marker (first or retried, see PutMessages) and so after the send it
	// serves began, never from the message's Timestamp. That is the caller's
	// and may be any time: dated from a timestamp older than cmidTTL, a marker
	// would be written already expired, TTL could reap it straight away, and
	// the sender's retry would be written as a second message.
	cmidTTL = 30 * 24 * time.Hour

	// messages table attributes
	attrPK            = "pk"
	attrSK            = "sk"
	attrSeq           = "seq"
	attrLastSeq       = "last_seq"
	attrLastUnreadSeq = "last_unread_seq"
	attrLastEventSeq  = "last_event_seq" // #counter row: event-log head (maintained == last_seq until edits/deletes diverge it)
	attrSenderID      = "sender_id"
	attrContent       = "content"
	attrTS            = "ts"
	attrUnreadSeq     = "unread_seq"
	attrEventSeq      = "event_seq"       // msg# row: the message's current event-log sequence (== seq while every event is a new message); the client's optimistic-concurrency token
	attrLastEditedTs  = "last_edited_ts"  // msg# row: when the message's content was last edited (absent until edited); a delete leaves it untouched
	attrMessageID     = "message_id"      // evt# row: the message this event concerns (msg# rows encode it in the sk instead); a run's first message
	attrEventType     = "event_type"      // evt# row: the messaging.EventType recorded (create/edit/delete)
	attrFirstEventSeq = "first_event_seq" // evt# row: the first event_seq of the run of sends the row covers, the sk being its last (absent = the sk, a run of one; see runItem)
	attrExpiresAt     = "expires_at"      // DynamoDB TTL attribute (epoch seconds)

	// msg# row: the client message ID a user's client sent the message with
	// (messaging.Message.ClientMessageID), raw bytes. Present only on a
	// message sent FromClient, and absent on every message stored before it
	// was written; written by the send alone (see messageItem), and an edit or
	// delete SETs only the attributes it names, so it survives both. The
	// messages table has no index, so it projects nowhere.
	attrClientMsgID = "cmid"

	// A cash message's return offer (messaging.CashMessageReturn) rides its
	// own msg# row: return_intent is written by the send that offers it and
	// never changed, returned is set by MarkCashMessageReturned. The row is
	// the only place the offer is read from, and it is one point read with
	// the message, so the offer needs no table, key or index of its own. No
	// read but GetCashMessageReturn decodes either attribute (messageFromItem
	// ignores them), and an edit or delete SETs only the attributes it names,
	// so both survive every later change to the message.
	attrReturnIntent = "return_intent" // msg# row: the intent ID the return must use, raw bytes; present only on a message sent with a return offer
	attrReturned     = "returned"      // msg# row: BOOL true once the payment has been returned; absent until then

	// message_pointers table, group items. The member is carried by the sk
	// alone (see pointerSK / userIDFromPointerSK), as the chat is by the pk.
	ptrPrefix = "ptr#"
	// One attribute pair per stored pointer type on the ptr# item (see
	// memberPointerAttrs): the pointer's value and its last-advanced timestamp.
	attrDeliveredVal = "delivered_value"
	attrDeliveredTS  = "delivered_ts"
	attrReadVal      = "read_value"
	attrReadTS       = "read_ts"
	// A READ pointer's unread_seq record, beside its pair: the unread_seq of
	// the message at the pointer's value (messagingpb.Pointer.unread_seq) and
	// the value it was recorded for. Written only by a READ advance, in the
	// same update as the pair, and reported only while the recorded value is
	// read_value (see pointerUnreadSeq), so a writer that moves read_value
	// without them (a server from before they were written) leaves a record
	// that is ignored rather than wrong. Absent on a pointer last advanced
	// before then; never backfilled.
	attrReadUnreadSeq    = "read_unread_seq"
	attrReadUnreadSeqFor = "read_unread_seq_for"

	// message_pointers table, DM item. One item per chat; each member's
	// attributes for a type are keyed by the member's hex ID under these
	// prefixes — the group item's attribute names plus a separator (see
	// dmPointerAttrs). A value prefix and any other prefix must never be a
	// prefix of one another, as dmPointersFromItem finds pointers by their
	// value prefix.
	skDmPointers             = "#ptrs"
	dmDeliveredValPrefix     = attrDeliveredVal + "#"
	dmDeliveredTSPrefix      = attrDeliveredTS + "#"
	dmReadValPrefix          = attrReadVal + "#"
	dmReadTSPrefix           = attrReadTS + "#"
	dmReadUnreadSeqPrefix    = attrReadUnreadSeq + "#"
	dmReadUnreadSeqForPrefix = attrReadUnreadSeqFor + "#"

	// message_reactions table (aggregates, keyed by chat)
	aggPrefix  = "agg#"
	metaPrefix = "meta#"

	attrEmoji           = "emoji"
	attrReactorCount    = "reactor_count"
	attrReactionVersion = "version"
	attrSample          = "sample" // agg# row map: user hex -> { version: added at, ts: reacted nanos, boost: the user's total in micro-USD (absent when 0) }; a reserved word, so always named through a placeholder
	attrSampleVersion   = "version"
	attrSampleTs        = "ts"
	attrSampleBoost     = "boost"
	attrBoostMicros     = "boost_micros"  // agg# row: the emoji's boost total in micro-USD; reactor and self rows: the user's own, present only when boosted; ledger row: the one payment's value
	attrBoosterCount    = "booster_count" // agg# row: how many of the emoji's reactors are boosted, moved in the same compare-and-set as the sample (see aggState.boosters)
	attrTypeCount       = "type_count"    // meta# row: emoji currently active on the message

	// message_reactors table (one row per current reaction, keyed by message).
	// The member is carried by the sk under the same prefix the chat store uses
	// for its membership rows.
	userPrefix = "user#"

	attrReactedTs    = "reacted_ts"      // display timestamp, projected into both indexes
	attrEmojiVersion = "emoji_version"   // "<emoji hex>#<padded version>": the by_version LSI sort key, carried by PLAIN reactor rows alone
	attrReactorVer   = "reactor_version" // boosted reactor rows: the version that added the reactor, which emoji_version carried while the row was plain
	attrEmojiBoost   = "emoji_boost"     // "<emoji hex>#<padded micro-USD total>#<padded version>": the by_boost GSI sort key, carried by BOOSTED reactor rows alone

	// A reactor row sits in exactly one of two indexes, decided by which sort
	// key it carries. A plain row carries emoji_version and is in lsiByVersion,
	// which orders a message's plain reactors by (emoji, version): queried
	// under one emoji's prefix it yields that emoji's plain reactors in
	// reaction order, and being local it is read strongly consistently. A
	// boosted row carries emoji_boost instead (its boost moves emoji_version to
	// reactor_version) and is in gsiByBoost, which orders a message's boosted
	// reactors by (emoji, total, version), so one emoji's boosters are a key
	// range read most money first — the emoji leads the key rather than being
	// a filter, since DynamoDB applies Limit before a filter and a page of
	// one emoji's boosters would otherwise walk the message's other boosters
	// a Limit at a time. A global index was chosen
	// because it can be added to the table that exists; the price is that it
	// is read eventually consistent, which the Store contract allows for the
	// boosted head of the rare emoji that is read from here at all (see
	// below): a boost that has just landed may be missing for a moment, and
	// the booster appears on the next read.
	// GetReactors reads the head from gsiByBoost only for an emoji with more
	// boosters than its sample holds: up to MaxStoredSampleReactors of them
	// the aggregate's sample, read strongly consistently for the version
	// anyway, is every booster, which its booster count attests (see
	// aggState.boosters), and serves the head exactly and for free, so the
	// index's lag reaches only the rare emoji past that size, and a
	// table without the index serves every message until one gets there
	// (the rollout order: deploy, add the index and wait for it to be
	// active, then let boosts be recorded). The tail is lsiByVersion, and no
	// row can appear in both. The split gives up one
	// read: every reactor of an emoji by recency, boosted or not, is no longer
	// one index range but a merge of the emoji's boosters (read whole from
	// gsiByBoost and re-sorted by version) with the lsiByVersion range, which
	// costs the booster count per page. Nothing serves that order today, and
	// boosters are few by nature since boosting costs money, so the layout
	// favours the order that is served (decided 2026-10-14). The aggregate
	// rows live in the other table, so nothing but reactor rows ever carries
	// either key.
	lsiByVersion = "by_version"
	gsiByBoost   = "by_boost"

	// message_self_reactions table (one row per current reaction, keyed by
	// viewer). The version that added the reaction, when, and the viewer's
	// boost total are the row's attributes beyond its keys.
	attrSelfVersion   = "version"
	attrSelfReactedTs = "reacted_ts" // the reactor row's reacted_ts, copied

	// message_reaction_boosts table (one row per boost, keyed by message; see messaging/boost.go).
	boostPrefix         = "boost#"
	attrBoostUser       = "user_id"       // the booster, raw bytes
	attrBoostAmount     = "amount"        // the payment as made: a marshalled commonpb.CryptoPaymentAmount
	attrBoostTs         = "ts"            // epoch nanos
	attrBoostEmojiVer   = "emoji_version" // "<emoji hex>#<padded version>": the by_emoji_version LSI sort key, chronological within an emoji
	lsiBoostsByEmojiVer = "by_emoji_version"

	// maxSummaryRefGap bounds how far apart two requested message IDs may be for
	// GetReactionSummariesByRefs to cover both with one range query. Refs usually
	// arrive as a page of consecutive IDs, which is one query; a scattered batch is
	// split into runs so that no query reads a long stretch of aggregates nobody
	// asked for.
	maxSummaryRefGap = 64

	// DynamoDB transaction cancellation / condition codes
	codeConditionalCheckFailed = "ConditionalCheckFailed"
	codeTransactionConflict    = "TransactionConflict"

	maxPutMessageAttempts = 32
	maxBatchGetKeys       = 100

	// A reaction transition is a transaction of two to five items — the reactor
	// row, the emoji's aggregate, (when an emoji activates or empties) the
	// message's type-count row, (in a group) the viewer-keyed copy, and (for
	// a boost) the ledger row — and
	// every transition on an emoji contends on its aggregate, as membership
	// transitions contend on a group's #meta (see chat/dynamodb). Both failures
	// that contention produces are absorbed with a bounded number of attempts:
	// a lost compare-and-set retries from the value the failure returned, with
	// no extra read, and a transaction conflict after a fresh read (see
	// absorbReactionFailure). Unlike membership, both wait before retrying (short,
	// jittered, doubling): a roster changes rarely, so an immediate retry there
	// wins, but a popular message draws many writers to one row at once, and a
	// writer that retries immediately keeps landing behind the next winner until
	// its budget is gone. The ceiling is what one aggregate's transactional
	// throughput allows; an emoji whose reaction rate exceeds it is the signal to
	// revisit.
	maxReactionAttempts = 16
	reactionBackoffBase = 2 * time.Millisecond
	reactionBackoffMax  = 100 * time.Millisecond
)

type store struct {
	client             *dynamodb.Client
	messagesTable      string
	pointersTable      string
	reactionsTable     string
	reactorsTable      string
	selfReactionsTable string
	boostsTable        string

	// beforeSendWrite, when set, runs between a send's state read and its
	// transaction (see PutMessages). Tests use it to land a concurrent send in
	// that gap; it is nil in production.
	beforeSendWrite func()

	// beforeReactionWrite, when set, runs between a reaction write's state read
	// and its transaction. Tests use it to land a concurrent write in that gap;
	// it is nil in production.
	beforeReactionWrite func()

	// onReactorQuery, when set, is told the index of every query GetReactors
	// makes on the reactors table. Tests use it to pin which index a read
	// touched; it is nil in production.
	onReactorQuery func(index string)
}

// NewInDynamoDB returns a messaging.Store backed by the given DynamoDB tables.
// Use CreateTables to provision them.
func NewInDynamoDB(client *dynamodb.Client, messagesTable, pointersTable, reactionsTable, reactorsTable, selfReactionsTable, boostsTable string) messaging.Store {
	return &store{
		client:             client,
		messagesTable:      messagesTable,
		pointersTable:      pointersTable,
		reactionsTable:     reactionsTable,
		reactorsTable:      reactorsTable,
		selfReactionsTable: selfReactionsTable,
		boostsTable:        boostsTable,
	}
}

func (s *store) PutMessage(
	ctx context.Context,
	chatID *commonpb.ChatId,
	senderID *commonpb.UserId,
	content []*messagingpb.Content,
	ts time.Time,
	clientMessageID *messagingpb.ClientMessageId,
	countsTowardUnread bool,
) (*messaging.Message, bool, error) {
	msgs, created, err := s.PutMessages(ctx, chatID, []messaging.MessageInput{{
		SenderID:           senderID,
		Content:            content,
		Timestamp:          ts,
		ClientMessageID:    clientMessageID,
		CountsTowardUnread: countsTowardUnread,
	}})
	if err != nil {
		return nil, false, err
	}
	return msgs[0], created, nil
}

func (s *store) PutMessages(
	ctx context.Context,
	chatID *commonpb.ChatId,
	inputs []messaging.MessageInput,
) ([]*messaging.Message, bool, error) {
	if err := messaging.ValidateMessageInputs(inputs); err != nil {
		return nil, false, err
	}
	contentBlobs := make([][]types.AttributeValue, len(inputs))
	clientMessageIDs := make([]*messagingpb.ClientMessageId, len(inputs))
	timestamps := make([]time.Time, len(inputs))
	for i, in := range inputs {
		blobs, err := marshalContent(in.Content)
		if err != nil {
			return nil, false, err
		}
		contentBlobs[i] = blobs
		clientMessageIDs[i] = in.ClientMessageID
		timestamps[i] = in.Timestamp
	}

	for attempt := 0; attempt < maxPutMessageAttempts; attempt++ {
		// A retry means another write got to the chat first. A send among
		// them took a lower ID than this batch will and, being sent while this
		// one waited, a later timestamp, so the timestamps the batch came with
		// are stale: stamp the retried attempt with a fresh reading of the
		// clock, or time would run backwards against the IDs (see
		// messaging.Store.PutMessages).
		//
		// The same reading dates this attempt's idempotency markers, whatever
		// the timestamps (see cmidTTL), rounded up to the whole second TTL
		// counts in so that rounding never shortens a marker's life.
		now := time.Now().UTC()
		markerExpiresAt := avN(uint64(now.Add(cmidTTL + time.Second - 1).Unix()))
		if attempt > 0 {
			for i := range timestamps {
				timestamps[i] = now
			}
		}

		// The idempotency markers (each its own partition) and the chat's
		// sequence counter are all exact keys, so one consistent batch read
		// fetches them together.
		markers, lastSeq, lastUnread, lastEventSeq, err := s.readSendState(ctx, chatID, clientMessageIDs)
		if err != nil {
			return nil, false, err
		}
		switch {
		case len(markers) == len(inputs):
			// Fast idempotent path: a prior send with these client message IDs
			// wins. The markers were just read strongly-consistent, so the
			// messages they point at are committed; read them back
			// strongly-consistent too, else a lagging replica could spuriously
			// miss (or return stale content for) a message that provably exists.
			msgs, err := s.replayMessages(ctx, chatID, inputs, markers)
			return msgs, false, err
		case len(markers) > 0:
			// A batch commits whole, but a batch read is not a snapshot of it:
			// each item is serializable against the transaction on its own, so a
			// batch get issued while an identical batch commits can see some of
			// its markers and not the rest. Settle it with a transactional read,
			// which sees a committed batch whole or not at all: a partial answer
			// there is not a race but the IDs spent by other sends (see
			// messaging.ErrPartialReplay).
			markers, err = s.readMarkersIsolated(ctx, chatID, clientMessageIDs)
			if err != nil {
				if reasons, ok := cancellationReasons(err); ok && isRetryable(reasons) {
					continue // a write to these markers is in flight; read again
				}
				return nil, false, err
			}
			switch {
			case len(markers) == len(inputs):
				msgs, err := s.replayMessages(ctx, chatID, inputs, markers)
				return msgs, false, err
			case len(markers) > 0:
				return nil, false, messaging.ErrPartialReplay
			}
			// Every marker is gone (TTL reaped them since the batch read):
			// re-read the counter and send fresh.
			continue
		}

		// Each message takes the next seq and event seq in batch order, and the
		// unread seq carries through the batch as it would over the same sends
		// made one at a time. event_seq is assigned from the event-log head:
		// while every event is a new message it advances in lockstep with the
		// message ID; edits and deletes advance it without minting a seq.
		nextSeq, nextUnread, nextEventSeq := lastSeq, lastUnread, lastEventSeq
		msgs := make([]*messaging.Message, len(inputs))
		// [0] advances both heads under an optimistic lock on both, so the whole
		// transaction rolls back together — no leaked sequence numbers. Locking
		// on last_event_seq (not just last_seq) is what lets edits and deletes —
		// which advance only the event-log head — serialize against sends. The
		// heads move once, by the whole batch. Then per message i:
		// [1+2i] the message's current materialized state, read by ID for
		//        history and carrying its current event_seq;
		// [2+2i] the idempotency marker. It is transient — only the message,
		//        counter, and event-log entry are permanent — so it carries a
		//        TTL for auto-reaping, cmidTTL from this attempt's clock
		//        reading;
		// and last, [1+2n] the append-only event-log entry for the whole
		//        batch: one run row covering its n sends (see runItem), read as
		//        a gapless event-ordered range for delta catch-up. Minted under
		//        the same counter lock, so its event_seqs are unique.
		// The batch is bounded (messaging.MaxMessagesPerPut) so the transaction
		// never exceeds DynamoDB's 100 items.
		items := make([]types.TransactWriteItem, 0, 2+2*len(inputs))
		items = append(items, types.TransactWriteItem{}) // [0], filled once the heads are known
		for i, in := range inputs {
			nextSeq++
			nextEventSeq++
			if in.CountsTowardUnread {
				nextUnread++
			}
			msg := &messaging.Message{
				ChatID:        &commonpb.ChatId{Value: append([]byte(nil), chatID.Value...)},
				ID:            &messagingpb.MessageId{Value: nextSeq},
				SenderID:      in.SenderID,
				Content:       in.Content,
				Timestamp:     timestamps[i],
				UnreadSeq:     nextUnread,
				EventSequence: nextEventSeq,
			}
			if in.FromClient {
				msg.ClientMessageID = in.ClientMessageID // written onto the row, see messageItem
			}
			msgs[i] = msg
			items = append(items,
				types.TransactWriteItem{Put: &types.Put{
					TableName:           aws.String(s.messagesTable),
					Item:                s.messageItem(msg, contentBlobs[i], in.ReturnIntentID),
					ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
				}},
				types.TransactWriteItem{Put: &types.Put{
					TableName: aws.String(s.messagesTable),
					Item: map[string]types.AttributeValue{
						attrPK:        avS(cmidPK(chatID, in.ClientMessageID)),
						attrSK:        avS(skMarker),
						attrSeq:       avN(nextSeq),
						attrExpiresAt: markerExpiresAt,
					},
					ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
				}},
			)
		}
		items = append(items, types.TransactWriteItem{Put: &types.Put{
			TableName:           aws.String(s.messagesTable),
			Item:                s.runItem(chatID, msgs[0], len(msgs)),
			ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
		}})
		items[0] = types.TransactWriteItem{Update: &types.Update{
			TableName: aws.String(s.messagesTable),
			Key: map[string]types.AttributeValue{
				attrPK: avS(chatPK(chatID)),
				attrSK: avS(skCounter),
			},
			UpdateExpression:    aws.String(fmt.Sprintf("SET %s = :nextSeq, %s = :nextUnread, %s = :nextEventSeq", attrLastSeq, attrLastUnreadSeq, attrLastEventSeq)),
			ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s) OR (%s = :expectedSeq AND %s = :expectedEventSeq)", attrPK, attrLastSeq, attrLastEventSeq)),
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":nextSeq":          avN(nextSeq),
				":nextUnread":       avN(nextUnread),
				":nextEventSeq":     avN(nextEventSeq),
				":expectedSeq":      avN(lastSeq),
				":expectedEventSeq": avN(lastEventSeq),
			},
		}}

		if s.beforeSendWrite != nil {
			s.beforeSendWrite()
		}
		_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
		if err == nil {
			return msgs, true, nil
		}

		reasons, ok := cancellationReasons(err)
		if !ok {
			return nil, false, err
		}
		// reasons index matches TransactItems order (see above). A failed marker
		// means a concurrent send already spent that client message ID: re-read,
		// and the next attempt answers as a replay, a partial reuse, or — for a
		// marker DynamoDB's TTL reaped meanwhile — a fresh send.
		if len(reasons) == len(items) && markerConditionFailed(reasons, len(inputs)) {
			continue
		}
		if isRetryable(reasons) {
			continue
		}
		return nil, false, err
	}
	return nil, false, fmt.Errorf("put messages exhausted retries for chat %s", hex.EncodeToString(chatID.Value))
}

// markerConditionFailed reports whether any of a send transaction's idempotency
// marker puts (index 2+2i for message i, see PutMessages) failed its condition.
func markerConditionFailed(reasons []string, n int) bool {
	for i := 0; i < n; i++ {
		if reasons[2+2*i] == codeConditionalCheckFailed {
			return true
		}
	}
	return false
}

// replayMessages answers a replayed PutMessages: the messages the batch's
// markers (keyed by cmid pk) point at, in batch order. Every marker was read
// strongly consistent and each is written in its message's transaction, so a
// marker whose message is missing is corruption, not a race.
func (s *store) replayMessages(ctx context.Context, chatID *commonpb.ChatId, inputs []messaging.MessageInput, markers map[string]uint64) ([]*messaging.Message, error) {
	ids := make(map[uint64]struct{}, len(markers))
	for _, seq := range markers {
		ids[seq] = struct{}{}
	}
	byID, err := s.getMessagesByIDs(ctx, chatID, ids)
	if err != nil {
		return nil, err
	}
	msgs := make([]*messaging.Message, len(inputs))
	for i, in := range inputs {
		seq := markers[cmidPK(chatID, in.ClientMessageID)]
		msg, ok := byID[seq]
		if !ok {
			return nil, fmt.Errorf("idempotency marker for chat %s names missing message %d", hex.EncodeToString(chatID.Value), seq)
		}
		msgs[i] = msg
	}
	// A marker is keyed by chat and client message ID alone, so it may name
	// another sender's message: that is no retry of this batch.
	if err := messaging.ValidateReplay(inputs, msgs); err != nil {
		return nil, err
	}
	return msgs, nil
}

func (s *store) EditMessage(
	ctx context.Context,
	chatID *commonpb.ChatId,
	messageID *messagingpb.MessageId,
	content []*messagingpb.Content,
	editedTs time.Time,
	expectedEventSeq uint64,
) (*messaging.Message, error) {
	contentBlobs, err := marshalContent(content)
	if err != nil {
		return nil, err
	}

	for attempt := 0; attempt < maxPutMessageAttempts; attempt++ {
		// The event-log head lives on the counter row. The edit advances it by one
		// without touching last_seq (no new message ID), so event_seq diverges from
		// the message ID here. Read it strongly-consistent, then lock on it below.
		head, err := s.lastEventSeq(ctx, chatID)
		if err != nil {
			return nil, err
		}
		if head == 0 {
			return nil, messaging.ErrMessageNotFound // no counter → no messages
		}
		newEventSeq := head + 1

		_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				// [0] advance the event-log head under an optimistic lock, serializing
				// this edit against concurrent sends and other edits/deletes (all of
				// which advance last_event_seq). last_seq is deliberately left alone.
				{Update: &types.Update{
					TableName:           aws.String(s.messagesTable),
					Key:                 map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(skCounter)},
					UpdateExpression:    aws.String(fmt.Sprintf("SET %s = :newEventSeq", attrLastEventSeq)),
					ConditionExpression: aws.String(fmt.Sprintf("%s = :head", attrLastEventSeq)),
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":newEventSeq": avN(newEventSeq),
						":head":        avN(head),
					},
				}},
				// [1] replace the content, stamp the edit time, and re-stamp the
				// message's event_seq to the new head (its current-state token), guarded
				// on the caller's expected event_sequence — a stale expectation is a
				// CONFLICT, never a clobber. ALL_OLD lets us tell a missing message from
				// a stale one without a second read.
				{Update: &types.Update{
					TableName:           aws.String(s.messagesTable),
					Key:                 map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(msgSK(messageID.Value))},
					UpdateExpression:    aws.String(fmt.Sprintf("SET %s = :content, %s = :newEventSeq, %s = :editedTs", attrContent, attrEventSeq, attrLastEditedTs)),
					ConditionExpression: aws.String(fmt.Sprintf("attribute_exists(%s) AND %s = :expected", attrPK, attrEventSeq)),
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":content":     &types.AttributeValueMemberL{Value: contentBlobs},
						":newEventSeq": avN(newEventSeq),
						":editedTs":    avN(uint64(editedTs.UnixNano())),
						":expected":    avN(expectedEventSeq),
					},
					ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
				}},
				// [2] append the edit to the event log (evt#<newEventSeq>) so the
				// catch-up read (GetEventDelta) joins and surfaces it. Minted under the
				// same counter lock as [0], so its event_seq is unique.
				{Put: &types.Put{
					TableName:           aws.String(s.messagesTable),
					Item:                s.eventItem(chatID, newEventSeq, messageID.Value, messaging.EventTypeMessageEdited, editedTs),
					ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
				}},
			},
		})
		if err == nil {
			// Re-read strongly-consistent: an eventually-consistent read right after
			// the commit can still return the pre-edit content/event_seq, which would
			// surface stale state to the caller and to the broadcast.
			return s.getMessage(ctx, chatID, messageID) // canonical edited state
		}

		var tce *types.TransactionCanceledException
		if !errors.As(err, &tce) || len(tce.CancellationReasons) != 3 {
			return nil, err
		}
		// reasons index matches TransactItems order: [0]=counter, [1]=message,
		// [2]=event-log entry.
		counterReason, msgReason, eventReason := tce.CancellationReasons[0], tce.CancellationReasons[1], tce.CancellationReasons[2]

		// A failed message condition is terminal: either the message is gone or the
		// caller's expected event_sequence is stale. Distinguish via the ALL_OLD item
		// carried on the cancellation reason.
		if aws.ToString(msgReason.Code) == codeConditionalCheckFailed {
			if len(msgReason.Item) == 0 {
				return nil, messaging.ErrMessageNotFound
			}
			current, err := messageFromItem(chatID, msgReason.Item)
			if err != nil {
				return nil, err
			}
			return current, messaging.ErrEventSequenceConflict
		}
		// The head moved under us (a concurrent send/edit/delete that didn't touch this
		// message — which fails the counter lock and, in lockstep, the evt# guard), or
		// a transient transaction conflict: re-read the head and retry.
		if isRetryable([]string{aws.ToString(counterReason.Code), aws.ToString(msgReason.Code), aws.ToString(eventReason.Code)}) {
			continue
		}
		return nil, err
	}
	return nil, fmt.Errorf("edit message exhausted retries for chat %s", hex.EncodeToString(chatID.Value))
}

func (s *store) DeleteMessage(
	ctx context.Context,
	chatID *commonpb.ChatId,
	messageID *messagingpb.MessageId,
	deletedBy *commonpb.UserId,
	deletedTs time.Time,
	expectedEventSeq uint64,
) (*messaging.Message, error) {
	// The tombstone is a single DeletedContent that replaces the message's content.
	// message_id, unread_seq and ts are left untouched.
	deleted := &messagingpb.DeletedContent{DeletedTs: timestamppb.New(deletedTs)}
	if deletedBy != nil {
		deleted.DeletedBy = &commonpb.UserId{Value: append([]byte(nil), deletedBy.Value...)}
	}
	contentBlobs, err := marshalContent([]*messagingpb.Content{{
		Type: &messagingpb.Content_Deleted{Deleted: deleted},
	}})
	if err != nil {
		return nil, err
	}

	for attempt := 0; attempt < maxPutMessageAttempts; attempt++ {
		// The event-log head lives on the counter row. The delete advances it by one
		// without touching last_seq (no new message ID), so event_seq diverges from
		// the message ID here. Read it strongly-consistent, then lock on it below.
		head, err := s.lastEventSeq(ctx, chatID)
		if err != nil {
			return nil, err
		}
		if head == 0 {
			return nil, messaging.ErrMessageNotFound // no counter → no messages
		}
		newEventSeq := head + 1

		_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
			TransactItems: []types.TransactWriteItem{
				// [0] advance the event-log head under an optimistic lock, serializing
				// this delete against concurrent sends and other edits/deletes (all of
				// which advance last_event_seq). last_seq is deliberately left alone.
				{Update: &types.Update{
					TableName:           aws.String(s.messagesTable),
					Key:                 map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(skCounter)},
					UpdateExpression:    aws.String(fmt.Sprintf("SET %s = :newEventSeq", attrLastEventSeq)),
					ConditionExpression: aws.String(fmt.Sprintf("%s = :head", attrLastEventSeq)),
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":newEventSeq": avN(newEventSeq),
						":head":        avN(head),
					},
				}},
				// [1] tombstone the message and re-stamp its event_seq to the new head
				// (its current-state token), guarded on the caller's expected
				// event_sequence — a stale expectation is a CONFLICT, never a clobber.
				// ALL_OLD lets us tell a missing message from a stale one without a
				// second read.
				{Update: &types.Update{
					TableName:           aws.String(s.messagesTable),
					Key:                 map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(msgSK(messageID.Value))},
					UpdateExpression:    aws.String(fmt.Sprintf("SET %s = :content, %s = :newEventSeq", attrContent, attrEventSeq)),
					ConditionExpression: aws.String(fmt.Sprintf("attribute_exists(%s) AND %s = :expected", attrPK, attrEventSeq)),
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":content":     &types.AttributeValueMemberL{Value: contentBlobs},
						":newEventSeq": avN(newEventSeq),
						":expected":    avN(expectedEventSeq),
					},
					ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
				}},
				// [2] append the delete to the event log (evt#<newEventSeq>) so the
				// catch-up read (GetEventDelta) joins and surfaces it. Minted under the
				// same counter lock as [0], so its event_seq is unique.
				{Put: &types.Put{
					TableName:           aws.String(s.messagesTable),
					Item:                s.eventItem(chatID, newEventSeq, messageID.Value, messaging.EventTypeMessageDeleted, deletedTs),
					ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
				}},
			},
		})
		if err == nil {
			// Re-read strongly-consistent: an eventually-consistent read right after
			// the commit can still return the pre-delete (non-tombstone) state, which
			// would surface stale content to the caller and make NewMessageDeletedEvent
			// dereference a Deleted that isn't there.
			return s.getMessage(ctx, chatID, messageID) // canonical tombstone
		}

		var tce *types.TransactionCanceledException
		if !errors.As(err, &tce) || len(tce.CancellationReasons) != 3 {
			return nil, err
		}
		// reasons index matches TransactItems order: [0]=counter, [1]=message,
		// [2]=event-log entry.
		counterReason, msgReason, eventReason := tce.CancellationReasons[0], tce.CancellationReasons[1], tce.CancellationReasons[2]

		// A failed message condition is terminal: either the message is gone or the
		// caller's expected event_sequence is stale. Distinguish via the ALL_OLD item
		// carried on the cancellation reason.
		if aws.ToString(msgReason.Code) == codeConditionalCheckFailed {
			if len(msgReason.Item) == 0 {
				return nil, messaging.ErrMessageNotFound
			}
			current, err := messageFromItem(chatID, msgReason.Item)
			if err != nil {
				return nil, err
			}
			return current, messaging.ErrEventSequenceConflict
		}
		// The head moved under us (a concurrent send/delete that didn't touch this
		// message — which fails the counter lock and, in lockstep, the evt# guard),
		// or a transient transaction conflict: re-read the head and retry.
		if isRetryable([]string{aws.ToString(counterReason.Code), aws.ToString(msgReason.Code), aws.ToString(eventReason.Code)}) {
			continue
		}
		return nil, err
	}
	return nil, fmt.Errorf("delete message exhausted retries for chat %s", hex.EncodeToString(chatID.Value))
}

func (s *store) GetLatestEventSequence(ctx context.Context, chatID *commonpb.ChatId) (uint64, error) {
	// The event-log head is last_event_seq on the counter row. While every event
	// is a new message it equals the message-ID head; edits and deletes advance it
	// independently.
	return s.lastEventSeq(ctx, chatID)
}

// lastEventSeq returns the chat's event-log head (last_event_seq) from the counter
// row, or 0 when the chat has no messages yet. A counter present but missing
// last_event_seq is a migration gap and surfaces as an error (via parseN).
func (s *store) lastEventSeq(ctx context.Context, chatID *commonpb.ChatId) (uint64, error) {
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:            aws.String(s.messagesTable),
		Key:                  map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(skCounter)},
		ProjectionExpression: aws.String(attrLastEventSeq),
		ConsistentRead:       aws.Bool(true),
	})
	if err != nil {
		return 0, err
	}
	if len(out.Item) == 0 {
		return 0, nil // no counter yet → no messages
	}
	return parseN(out.Item[attrLastEventSeq])
}

func (s *store) GetLatestEventSequencesForChats(ctx context.Context, chatIDs []*commonpb.ChatId) (map[string]uint64, error) {
	// The head lives on each chat's counter row (last_event_seq). The rows are
	// addressable by exact key (chatPK, #counter), so batch-read them in one path,
	// mirroring GetMessagesByRefs — no per-chat round trip. Dedup so a repeated
	// chat ID collapses.
	seen := make(map[string]struct{}, len(chatIDs))
	var keys []map[string]types.AttributeValue
	for _, chatID := range chatIDs {
		k := string(chatID.Value)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		keys = append(keys, map[string]types.AttributeValue{
			attrPK: avS(chatPK(chatID)),
			attrSK: avS(skCounter),
		})
	}

	out := make(map[string]uint64)
	for start := 0; start < len(keys); start += maxBatchGetKeys {
		end := start + maxBatchGetKeys
		if end > len(keys) {
			end = len(keys)
		}

		// Strongly consistent, as the one-chat read is (see lastEventSeq and
		// the Store contract): a head that trails the log tells a client it
		// has caught up when it has not. Retry UnprocessedKeys until the batch
		// drains; they come back carrying the request's consistency.
		req := map[string]types.KeysAndAttributes{
			s.messagesTable: {
				Keys:                 keys[start:end],
				ProjectionExpression: aws.String(strings.Join([]string{attrPK, attrLastEventSeq}, ", ")),
				ConsistentRead:       aws.Bool(true),
			},
		}
		for len(req[s.messagesTable].Keys) > 0 {
			resp, err := s.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: req})
			if err != nil {
				return nil, err
			}
			for _, item := range resp.Responses[s.messagesTable] {
				// Items come back unordered and intermixed across chats; the owning
				// chat is recovered from the item's pk.
				seq, err := parseN(item[attrLastEventSeq])
				if err != nil {
					return nil, err
				}
				// A head of 0 is the proto default; leave it out so callers treat a
				// missing key and an explicit 0 identically.
				if seq == 0 {
					continue
				}
				out[string(chatIDFromPK(item).Value)] = seq
			}
			if unprocessed, ok := resp.UnprocessedKeys[s.messagesTable]; ok && len(unprocessed.Keys) > 0 {
				req = map[string]types.KeysAndAttributes{s.messagesTable: unprocessed}
			} else {
				break
			}
		}
	}
	return out, nil
}

// GetEventDelta reads the event log in (afterEventSeq, headEventSeq], joins each
// event to its message's current state, and drops events superseded by a later one
// — see the Store interface for the full contract.
func (s *store) GetEventDelta(ctx context.Context, chatID *commonpb.ChatId, afterEventSeq, headEventSeq uint64, limit int) ([]*messaging.Message, uint64, error) {
	if limit <= 0 {
		limit = database.DefaultQueryOptions().Limit
	}
	if afterEventSeq >= headEventSeq {
		return nil, afterEventSeq, nil
	}

	// 1. Read the thin event rows covering (after, head], ascending. BETWEEN bounds
	//    the scan to the evt# prefix. The sort key encodes event_seq zero-padded, so
	//    lexicographic order is numeric order. The range is in the chat's own
	//    partition, so — unlike the eventually-consistent GSI this replaced — it is
	//    read strongly-consistent and gapless: no transient holes for the cursor to
	//    skip, no out-of-order propagation between events.
	//
	//    A row may be a run of sends keyed by its last event_seq (see runItem), so
	//    starting at after+1 also finds the run the cursor sits inside. The upper
	//    bound reaches a run's length past head so a run straddling head is read and
	//    clipped rather than missed: GetDelta's head comes from the counter and so
	//    always ends a run, but the contract takes any head. The Limit counts rows,
	//    each at least one event, so it always yields at least limit events or
	//    reaches the end.
	out, err := s.client.Query(ctx, &dynamodb.QueryInput{
		TableName:              aws.String(s.messagesTable),
		KeyConditionExpression: aws.String(fmt.Sprintf("%s = :pk AND %s BETWEEN :from AND :to", attrPK, attrSK)),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":   avS(chatPK(chatID)),
			":from": avS(evtSK(afterEventSeq + 1)),
			":to":   avS(evtSK(headEventSeq + messaging.MaxMessagesPerPut - 1)),
		},
		ScanIndexForward: aws.Bool(true), // ascending by event_seq
		Limit:            aws.Int32(int32(limit)),
		ConsistentRead:   aws.Bool(true),
	})
	if err != nil {
		return nil, 0, err
	}
	if len(out.Items) == 0 {
		return nil, afterEventSeq, nil
	}

	// Expand each row into its events, clipped to (after, head] and cut at limit
	// events. The log is gapless by construction, so the events must run
	// after+1, after+2, ... with no hole; a hole is corruption (or a run whose
	// bounds were misread) and fails the read rather than silently skipping a
	// message.
	type descriptor struct{ eventSeq, messageID uint64 }
	descriptors := make([]descriptor, 0, limit)
	ids := make(map[uint64]struct{}, limit)
	expected := afterEventSeq + 1
expand:
	for _, item := range out.Items {
		last, err := eventSeqFromEvtSK(asS(item[attrSK]))
		if err != nil {
			return nil, 0, err
		}
		firstMessageID, err := parseN(item[attrMessageID])
		if err != nil {
			return nil, 0, err
		}
		first := last
		if av, ok := item[attrFirstEventSeq]; ok {
			if first, err = parseN(av); err != nil {
				return nil, 0, err
			}
		}
		if first == 0 || first > last {
			return nil, 0, fmt.Errorf("event log row %d in chat %s has invalid first event %d", last, hex.EncodeToString(chatID.Value), first)
		}
		// Only the first event read may sit inside its row (the cursor's run);
		// every later row must start exactly where the last one ended.
		if len(descriptors) > 0 && first < expected {
			return nil, 0, fmt.Errorf("event log overlap in chat %s: row %d starts at %d, expected %d", hex.EncodeToString(chatID.Value), last, first, expected)
		}
		for k := max(first, expected); k <= last; k++ {
			if k > headEventSeq || len(descriptors) == limit {
				break expand
			}
			if k != expected {
				return nil, 0, fmt.Errorf("event log gap in chat %s: expected event %d, found %d", hex.EncodeToString(chatID.Value), expected, k)
			}
			messageID := firstMessageID + (k - first)
			descriptors = append(descriptors, descriptor{k, messageID})
			ids[messageID] = struct{}{}
			expected++
		}
	}
	if len(descriptors) == 0 {
		return nil, afterEventSeq, nil
	}
	// The cursor advances over every event scanned, survivor or not, so a wholly
	// superseded page still makes progress rather than re-reading. It may land
	// inside a run; the next page's range read finds that run again and resumes
	// past the cursor.
	nextCursor := descriptors[len(descriptors)-1].eventSeq

	// 2. Join each referenced message to its current materialized state.
	current, err := s.getMessagesByIDs(ctx, chatID, ids)
	if err != nil {
		return nil, 0, err
	}

	// 3. Emit in event order, dropping a superseded event: when the message's current
	//    event_sequence is past this event's, a newer event (later here, or — if past
	//    head — on the live stream) carries the up-to-date state, so this entry is
	//    stale. The survivor of each message is the one whose event_seq equals the
	//    message's current event_sequence, so each message appears at most once.
	msgs := make([]*messaging.Message, 0, len(descriptors))
	for _, d := range descriptors {
		cur := current[d.messageID]
		if cur == nil || cur.EventSequence > d.eventSeq {
			continue
		}
		msgs = append(msgs, cur)
	}
	return msgs, nextCursor, nil
}

// getMessagesByIDs fetches the current state of the given message IDs within one
// chat in a single strongly-consistent batch read, keyed by message ID. Missing
// IDs are simply absent from the map. It backs GetEventDelta's join.
func (s *store) getMessagesByIDs(ctx context.Context, chatID *commonpb.ChatId, ids map[uint64]struct{}) (map[uint64]*messaging.Message, error) {
	keys := make([]map[string]types.AttributeValue, 0, len(ids))
	for id := range ids {
		keys = append(keys, map[string]types.AttributeValue{
			attrPK: avS(chatPK(chatID)),
			attrSK: avS(msgSK(id)),
		})
	}

	out := make(map[uint64]*messaging.Message, len(ids))
	for start := 0; start < len(keys); start += maxBatchGetKeys {
		end := start + maxBatchGetKeys
		if end > len(keys) {
			end = len(keys)
		}
		req := map[string]types.KeysAndAttributes{
			s.messagesTable: {Keys: keys[start:end], ConsistentRead: aws.Bool(true)},
		}
		for len(req[s.messagesTable].Keys) > 0 {
			resp, err := s.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: req})
			if err != nil {
				return nil, err
			}
			for _, item := range resp.Responses[s.messagesTable] {
				msg, err := messageFromItem(chatID, item)
				if err != nil {
					return nil, err
				}
				out[msg.ID.Value] = msg
			}
			if unprocessed, ok := resp.UnprocessedKeys[s.messagesTable]; ok && len(unprocessed.Keys) > 0 {
				req = map[string]types.KeysAndAttributes{s.messagesTable: unprocessed}
			} else {
				break
			}
		}
	}
	return out, nil
}

func (s *store) GetMessage(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId) (*messaging.Message, error) {
	return s.getMessage(ctx, chatID, messageID)
}

// getMessage reads a single message by ID, or ErrMessageNotFound. The read is
// strongly consistent (see messaging.Store.GetMessage), which also lets callers
// read a message back immediately after mutating it (e.g. the delete
// tombstone): an eventually-consistent read could still return the
// pre-mutation state.
func (s *store) getMessage(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId) (*messaging.Message, error) {
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(s.messagesTable),
		Key: map[string]types.AttributeValue{
			attrPK: avS(chatPK(chatID)),
			attrSK: avS(msgSK(messageID.Value)),
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, err
	}
	if len(out.Item) == 0 {
		return nil, messaging.ErrMessageNotFound
	}
	return messageFromItem(chatID, out.Item)
}

func (s *store) GetCashMessageReturn(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId) (*messaging.Message, *messaging.CashMessageReturn, error) {
	// The whole row, strongly consistent: the message and its offer's state
	// are one snapshot, and a return being validated sees every mark that
	// completed before it (see the Store contract).
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(s.messagesTable),
		Key: map[string]types.AttributeValue{
			attrPK: avS(chatPK(chatID)),
			attrSK: avS(msgSK(messageID.Value)),
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, nil, err
	}
	if len(out.Item) == 0 {
		return nil, nil, messaging.ErrMessageNotFound
	}
	msg, err := messageFromItem(chatID, out.Item)
	if err != nil {
		return nil, nil, err
	}
	ret, err := cashMessageReturnFromItem(out.Item)
	if err != nil {
		return nil, nil, err
	}
	return msg, ret, nil
}

func (s *store) MarkCashMessageReturned(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId, intentID *commonpb.IntentId) error {
	// An invalid ID can match no offer (see ValidateMessageInputs).
	if intentID == nil || intentID.Validate() != nil {
		return messaging.ErrWrongReturnIntent
	}

	// One conditional update of the message's row, touching returned alone:
	// it moves no event-log head and no event_seq, so it needs no counter
	// lock and contends with no send, edit or delete. The condition is the
	// offer's own intent ID (a missing row, or one with no offer, has no
	// return_intent to equal it); ALL_OLD tells the three failures apart with
	// no second read. Setting true over true is the idempotent repeat.
	_, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.messagesTable),
		Key: map[string]types.AttributeValue{
			attrPK: avS(chatPK(chatID)),
			attrSK: avS(msgSK(messageID.Value)),
		},
		UpdateExpression:    aws.String(fmt.Sprintf("SET %s = :returned", attrReturned)),
		ConditionExpression: aws.String(fmt.Sprintf("%s = :intent", attrReturnIntent)),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":returned": &types.AttributeValueMemberBOOL{Value: true},
			":intent":   avB(intentID.Value),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if err == nil {
		return nil
	}
	var ccf *types.ConditionalCheckFailedException
	if !errors.As(err, &ccf) {
		return err
	}
	if len(ccf.Item) == 0 {
		return messaging.ErrMessageNotFound
	}
	if _, ok := ccf.Item[attrReturnIntent]; !ok {
		return messaging.ErrNoCashMessageReturn
	}
	return messaging.ErrWrongReturnIntent
}

// cashMessageReturnFromItem decodes a msg# row's return offer (see
// attrReturnIntent), nil when the row carries none.
func cashMessageReturnFromItem(item map[string]types.AttributeValue) (*messaging.CashMessageReturn, error) {
	av, ok := item[attrReturnIntent]
	if !ok {
		return nil, nil
	}
	ret := &messaging.CashMessageReturn{
		IntentID: &commonpb.IntentId{Value: append([]byte(nil), asB(av)...)},
	}
	if err := ret.IntentID.Validate(); err != nil {
		return nil, fmt.Errorf("message row holds a malformed return intent id: %w", err)
	}
	if returned, ok := item[attrReturned]; ok {
		b, ok := returned.(*types.AttributeValueMemberBOOL)
		if !ok {
			return nil, fmt.Errorf("expected bool attribute, got %T", returned)
		}
		ret.Returned = b.Value
	}
	return ret, nil
}

func (s *store) MessageExists(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId) (bool, error) {
	// Project to pk only so the content blobs are never read or decoded. The
	// read is strong: the message being asked about was, as often as not, just
	// delivered on the stream (see the Store contract).
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:            aws.String(s.messagesTable),
		Key:                  map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(msgSK(messageID.Value))},
		ProjectionExpression: aws.String(attrPK),
		ConsistentRead:       aws.Bool(true),
	})
	if err != nil {
		return false, err
	}
	return len(out.Item) > 0, nil
}

func (s *store) GetMessageUnreadSeq(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId) (uint64, bool, error) {
	// MessageExists' read, projected to the unread_seq as well: still no
	// content, and strong for the same reason (see the Store contract).
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:            aws.String(s.messagesTable),
		Key:                  map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(msgSK(messageID.Value))},
		ProjectionExpression: aws.String(attrPK + ", " + attrUnreadSeq),
		ConsistentRead:       aws.Bool(true),
	})
	if err != nil {
		return 0, false, err
	}
	if len(out.Item) == 0 {
		return 0, false, nil
	}
	unreadSeq, err := parseN(out.Item[attrUnreadSeq])
	if err != nil {
		return 0, false, err
	}
	return unreadSeq, true, nil
}

func (s *store) GetMessages(ctx context.Context, chatID *commonpb.ChatId, opts ...database.QueryOption) ([]*messaging.Message, error) {
	q := database.ApplyQueryOptions(opts...)

	input := &dynamodb.QueryInput{
		TableName:              aws.String(s.messagesTable),
		KeyConditionExpression: aws.String(fmt.Sprintf("%s = :pk AND begins_with(%s, :prefix)", attrPK, attrSK)),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":     avS(chatPK(chatID)),
			":prefix": avS(msgPrefix),
		},
		ScanIndexForward: aws.Bool(q.Order != commonpb.QueryOptions_DESC),
		// Every page, not only the newest: which pages reach the newest end
		// of the chat is not something the request says (see the Store
		// contract).
		ConsistentRead: aws.Bool(true),
	}
	if q.Limit > 0 {
		input.Limit = aws.Int32(int32(q.Limit))
	}
	if cursor, ok := messaging.IDFromPageToken(q.PagingToken); ok {
		input.ExclusiveStartKey = map[string]types.AttributeValue{
			attrPK: avS(chatPK(chatID)),
			attrSK: avS(msgSK(cursor)),
		}
	}

	out, err := s.client.Query(ctx, input)
	if err != nil {
		return nil, err
	}
	messages := make([]*messaging.Message, 0, len(out.Items))
	for _, item := range out.Items {
		msg, err := messageFromItem(chatID, item)
		if err != nil {
			return nil, err
		}
		messages = append(messages, msg)
	}
	return messages, nil
}

func (s *store) GetMessagesByRefs(ctx context.Context, refs []messaging.MessageRef) ([]*messaging.Message, error) {
	// Dedup and build the batch keys. Keys may span partitions (chats);
	// BatchGetItem handles a mixed set in one request.
	type dedupKey struct {
		chat string
		id   uint64
	}
	seen := make(map[dedupKey]struct{}, len(refs))
	var keys []map[string]types.AttributeValue
	for _, ref := range refs {
		k := dedupKey{chat: string(ref.ChatID.Value), id: ref.MessageID.Value}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		keys = append(keys, map[string]types.AttributeValue{
			attrPK: avS(chatPK(ref.ChatID)),
			attrSK: avS(msgSK(ref.MessageID.Value)),
		})
	}

	var out []*messaging.Message
	for start := 0; start < len(keys); start += maxBatchGetKeys {
		end := start + maxBatchGetKeys
		if end > len(keys) {
			end = len(keys)
		}

		// Strongly consistent (see the Store contract): a ref is often to a
		// message committed a moment ago. Retry UnprocessedKeys until the
		// batch drains; they come back carrying the request's consistency.
		req := map[string]types.KeysAndAttributes{
			s.messagesTable: {Keys: keys[start:end], ConsistentRead: aws.Bool(true)},
		}
		for len(req[s.messagesTable].Keys) > 0 {
			resp, err := s.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: req})
			if err != nil {
				return nil, err
			}
			for _, item := range resp.Responses[s.messagesTable] {
				// Items come back unordered and intermixed across chats, so the
				// owning chat is recovered from each item's pk rather than a param.
				msg, err := messageFromItem(chatIDFromPK(item), item)
				if err != nil {
					return nil, err
				}
				out = append(out, msg)
			}
			if unprocessed, ok := resp.UnprocessedKeys[s.messagesTable]; ok && len(unprocessed.Keys) > 0 {
				req = map[string]types.KeysAndAttributes{s.messagesTable: unprocessed}
			} else {
				break
			}
		}
	}

	// Order by (chatID, message ID): deterministic, and ascending by ID within a
	// single chat to match the single-chat batch contract.
	sort.Slice(out, func(i, j int) bool {
		if c := bytes.Compare(out[i].ChatID.Value, out[j].ChatID.Value); c != 0 {
			return c < 0
		}
		return out[i].ID.Value < out[j].ID.Value
	})
	return out, nil
}

func (s *store) GetPointers(ctx context.Context, chatID *commonpb.ChatId) ([]*messagingpb.Pointer, error) {
	if !chat.IsGroupChatID(chatID) {
		// A DM's pointers are one item: a point read.
		out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: aws.String(s.pointersTable),
			Key: map[string]types.AttributeValue{
				attrPK: avS(chatPK(chatID)),
				attrSK: avS(skDmPointers),
			},
		})
		if err != nil {
			return nil, err
		}
		return dmPointersFromItem(out.Item), nil
	}

	// Bound the query to the ptr# range: pointers are all a group's partition
	// holds today, and the bound keeps that true of the read if that ever
	// changes. sk order is member order, so the result is deterministic.
	var pointers []*messagingpb.Pointer
	var startKey map[string]types.AttributeValue
	for {
		out, err := s.client.Query(ctx, &dynamodb.QueryInput{
			TableName:              aws.String(s.pointersTable),
			KeyConditionExpression: aws.String(fmt.Sprintf("%s = :pk AND begins_with(%s, :prefix)", attrPK, attrSK)),
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":pk":     avS(chatPK(chatID)),
				":prefix": avS(ptrPrefix),
			},
			ExclusiveStartKey: startKey,
		})
		if err != nil {
			return nil, err
		}
		for _, item := range out.Items {
			pointers = append(pointers, memberPointersFromItem(item)...)
		}
		if len(out.LastEvaluatedKey) == 0 {
			break
		}
		startKey = out.LastEvaluatedKey
	}
	return pointers, nil
}

func (s *store) GetPointersForChats(ctx context.Context, refs []messaging.PointerRef) (map[string][]*messagingpb.Pointer, error) {
	// The refs name the members, so every item's key is known up front:
	// enumerate them and batch-read in one path, mirroring GetMessagesByRefs —
	// no per-chat partition scan. A group costs one key per named member; a DM
	// costs one key per chat, its single #ptrs item carrying both members. Dedup
	// so a repeated (chat, member) pair, or a repeated DM, collapses.
	type pairKey struct {
		chat string
		user string
	}
	seenPairs := make(map[pairKey]struct{})
	// The members each DM ref asked for: the #ptrs item carries both members,
	// but only the named ones are returned, honoring the contract.
	dmMembers := make(map[string]map[string]struct{})
	var keys []map[string]types.AttributeValue
	for _, ref := range refs {
		chatKey := string(ref.ChatID.Value)
		isGroup := chat.IsGroupChatID(ref.ChatID)
		if !isGroup {
			if _, dup := dmMembers[chatKey]; !dup {
				dmMembers[chatKey] = make(map[string]struct{})
				keys = append(keys, map[string]types.AttributeValue{
					attrPK: avS(chatPK(ref.ChatID)),
					attrSK: avS(skDmPointers),
				})
			}
		}
		for _, member := range ref.Members {
			pk := pairKey{chat: chatKey, user: string(member.Value)}
			if _, dup := seenPairs[pk]; dup {
				continue
			}
			seenPairs[pk] = struct{}{}
			if !isGroup {
				dmMembers[chatKey][pk.user] = struct{}{}
				continue
			}
			keys = append(keys, map[string]types.AttributeValue{
				attrPK: avS(chatPK(ref.ChatID)),
				attrSK: avS(pointerSK(member)),
			})
		}
	}

	out := make(map[string][]*messagingpb.Pointer)
	for start := 0; start < len(keys); start += maxBatchGetKeys {
		end := start + maxBatchGetKeys
		if end > len(keys) {
			end = len(keys)
		}

		// Retry UnprocessedKeys until the batch drains.
		req := map[string]types.KeysAndAttributes{
			s.pointersTable: {Keys: keys[start:end]},
		}
		for len(req[s.pointersTable].Keys) > 0 {
			resp, err := s.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: req})
			if err != nil {
				return nil, err
			}
			for _, item := range resp.Responses[s.pointersTable] {
				// Items come back unordered and intermixed across chats; the owning
				// chat is recovered from the item's pk (the pointers table stores no
				// chat_id attribute of its own).
				chatKey := string(chatIDFromPK(item).Value)
				if asS(item[attrSK]) != skDmPointers {
					out[chatKey] = append(out[chatKey], memberPointersFromItem(item)...)
					continue
				}
				for _, p := range dmPointersFromItem(item) {
					if _, wanted := dmMembers[chatKey][string(p.UserId.Value)]; wanted {
						out[chatKey] = append(out[chatKey], p)
					}
				}
			}
			if unprocessed, ok := resp.UnprocessedKeys[s.pointersTable]; ok && len(unprocessed.Keys) > 0 {
				req = map[string]types.KeysAndAttributes{s.pointersTable: unprocessed}
			} else {
				break
			}
		}
	}
	return out, nil
}

func (s *store) AdvancePointer(
	ctx context.Context,
	chatID *commonpb.ChatId,
	userID *commonpb.UserId,
	pointerType messagingpb.Pointer_Type,
	newValue *messagingpb.MessageId,
	unreadSeq uint64,
) (*messagingpb.Pointer, bool, error) {
	sk, attrs, err := pointerKey(chatID, userID, pointerType)
	if err != nil {
		return nil, false, err
	}

	now := time.Now().UTC()
	// The write names only this member's attributes for this type: on a DM's
	// shared item the peer's, and this member's other type, are never
	// touched.
	update := "SET #val = :v, #ts = :ts"
	names := map[string]string{
		"#val": attrs.val,
		"#ts":  attrs.ts,
	}
	values := map[string]types.AttributeValue{
		":v":  avN(newValue.Value),
		":ts": avN(uint64(now.UnixNano())),
	}
	if attrs.unreadSeq != "" {
		// A READ advance records the unread_seq with the value it belongs to,
		// in this same conditional write, so the record and the value it was
		// made for always land together. A read trusts the record only while
		// that value is still the pointer's (see pointerUnreadSeq).
		update += ", #useq = :useq, #useqFor = :v"
		names["#useq"] = attrs.unreadSeq
		names["#useqFor"] = attrs.unreadSeqFor
		values[":useq"] = avN(unreadSeq)
	}
	_, err = s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(s.pointersTable),
		Key: map[string]types.AttributeValue{
			attrPK: avS(chatPK(chatID)),
			attrSK: avS(sk),
		},
		UpdateExpression: aws.String(update),
		// Monotonic per type: the item may already exist for the member's other
		// type (or, on a DM, for the peer), so the guard is on this pair's value,
		// not the item.
		ConditionExpression:       aws.String("attribute_not_exists(#val) OR #val < :v"),
		ExpressionAttributeNames:  names,
		ExpressionAttributeValues: values,
	})
	if err != nil {
		var ccf *types.ConditionalCheckFailedException
		if errors.As(err, &ccf) {
			// Not advanced: the pointer is already at or past newValue. The
			// Store contract returns no pointer for a no-op, so the old item is
			// not asked for.
			return nil, false, nil
		}
		return nil, false, err
	}
	return messaging.NewPointer(pointerType, userID, newValue.Value, now, &unreadSeq), true, nil
}

// readSendState reads, strongly consistent and in one batch, a chat's counter
// row and the idempotency markers of the given client message IDs. markers
// holds the seq each existing marker points at, keyed by its cmid pk; an ID
// with no marker is absent. lastSeq, lastUnread, and lastEventSeq are zero
// when the counter does not yet exist (the chat's first send); on an existing
// counter lastEventSeq is always present (guaranteed by the maintain phase plus
// the one-time backfill). The batch is at most 1 + messaging.MaxMessagesPerPut
// keys, under maxBatchGetKeys. A batch read is serializable per item, not as a
// set, so a partial set of markers may be a concurrent send caught mid-commit
// (see readMarkersIsolated).
func (s *store) readSendState(ctx context.Context, chatID *commonpb.ChatId, clientMessageIDs []*messagingpb.ClientMessageId) (markers map[string]uint64, lastSeq, lastUnread, lastEventSeq uint64, err error) {
	keys := make([]map[string]types.AttributeValue, 0, 1+len(clientMessageIDs))
	keys = append(keys, map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(skCounter)})
	for _, id := range clientMessageIDs {
		keys = append(keys, markerKey(chatID, id))
	}
	req := map[string]types.KeysAndAttributes{
		s.messagesTable: {Keys: keys, ConsistentRead: aws.Bool(true)},
	}

	markers = make(map[string]uint64, len(clientMessageIDs))
	// Drain UnprocessedKeys; values accumulate across iterations, so an item
	// resolved early is retained while a throttled one is retried.
	for len(req[s.messagesTable].Keys) > 0 {
		resp, batchErr := s.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: req})
		if batchErr != nil {
			return nil, 0, 0, 0, batchErr
		}
		for _, item := range resp.Responses[s.messagesTable] {
			switch asS(item[attrSK]) {
			case skCounter:
				ls, perr := parseN(item[attrLastSeq])
				if perr != nil {
					return nil, 0, 0, 0, perr
				}
				lu, perr := parseN(item[attrLastUnreadSeq])
				if perr != nil {
					return nil, 0, 0, 0, perr
				}
				les, perr := parseN(item[attrLastEventSeq])
				if perr != nil {
					return nil, 0, 0, 0, perr
				}
				lastSeq, lastUnread, lastEventSeq = ls, lu, les
			case skMarker:
				seq, perr := parseN(item[attrSeq])
				if perr != nil {
					return nil, 0, 0, 0, perr
				}
				markers[asS(item[attrPK])] = seq
			}
		}
		if unprocessed, ok := resp.UnprocessedKeys[s.messagesTable]; ok && len(unprocessed.Keys) > 0 {
			req = map[string]types.KeysAndAttributes{s.messagesTable: unprocessed}
		} else {
			break
		}
	}
	return markers, lastSeq, lastUnread, lastEventSeq, nil
}

// readMarkersIsolated reads the idempotency markers of the given client message
// IDs in one TransactGetItems, keyed by cmid pk as readSendState keys them.
// Unlike a batch read it is serializable against a send's transaction as a
// whole, so it never returns part of one batch's markers; a write to them in
// flight cancels it with a TransactionConflict instead. It is the arbiter for a
// partial readSendState, so it runs only then. The read is at most
// messaging.MaxMessagesPerPut items, under TransactGetItems' 100.
func (s *store) readMarkersIsolated(ctx context.Context, chatID *commonpb.ChatId, clientMessageIDs []*messagingpb.ClientMessageId) (map[string]uint64, error) {
	items := make([]types.TransactGetItem, len(clientMessageIDs))
	for i, id := range clientMessageIDs {
		items[i] = types.TransactGetItem{Get: &types.Get{
			TableName: aws.String(s.messagesTable),
			Key:       markerKey(chatID, id),
		}}
	}
	out, err := s.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: items})
	if err != nil {
		return nil, err
	}
	markers := make(map[string]uint64, len(clientMessageIDs))
	// Responses are in request order, one per item; a missing marker is an
	// empty item.
	for i, r := range out.Responses {
		if len(r.Item) == 0 {
			continue
		}
		seq, err := parseN(r.Item[attrSeq])
		if err != nil {
			return nil, err
		}
		markers[cmidPK(chatID, clientMessageIDs[i])] = seq
	}
	return markers, nil
}

func (s *store) messageItem(msg *messaging.Message, contentBlobs []types.AttributeValue, returnIntentID *commonpb.IntentId) map[string]types.AttributeValue {
	// The message ID is encoded in the sk (msg#<padded seq>, see seqFromMsgSK)
	// and the chat ID is recovered from the pk (see chatIDFromPK), so neither is
	// duplicated onto the message item. The client message ID keys the separate
	// cmid# idempotency marker, and is written onto the item as well only when a
	// user's client sent the message (Message.ClientMessageID set, see
	// messaging.MessageInput.FromClient): readers need it then, for as long as
	// the message lives, and the marker is reaped by TTL.
	item := map[string]types.AttributeValue{
		attrPK:        avS(chatPK(msg.ChatID)),
		attrSK:        avS(msgSK(msg.ID.Value)),
		attrContent:   &types.AttributeValueMemberL{Value: contentBlobs},
		attrTS:        avN(uint64(msg.Timestamp.UnixNano())),
		attrUnreadSeq: avN(msg.UnreadSeq),
		// The event-log sequence at which this message reached its current state,
		// assigned from the chat's event-log head; the client's optimistic-concurrency
		// token. The append-only evt# rows (not this attribute) drive event-ordered
		// reads.
		attrEventSeq: avN(msg.EventSequence),
	}
	if msg.SenderID != nil {
		item[attrSenderID] = avB(msg.SenderID.Value)
	}
	// Written by the send alone and kept through edits and deletes (see
	// attrClientMsgID).
	if msg.ClientMessageID != nil {
		item[attrClientMsgID] = avB(msg.ClientMessageID.Value)
	}
	// The return offer's intent ID rides the row it offers (see
	// attrReturnIntent), written in the send's own transaction, so a message
	// is never visible without the offer it was sent with.
	if returnIntentID != nil {
		item[attrReturnIntent] = avB(returnIntentID.Value)
	}
	return item
}

// eventItem builds an evt#<event_seq> append-only event-log row: a thin descriptor
// of one event — the message_id it concerns, the event type, and when it happened.
// The event_seq is encoded in the sk (evt#<padded event_seq>, see eventSeqFromEvtSK).
// It deliberately does NOT carry the message body; the read path joins each event to
// the message's current state (see GetEventDelta). The type and ts are recorded so
// the log can later be read or filtered by what happened (e.g. deletions only)
// without that join.
func (s *store) eventItem(chatID *commonpb.ChatId, eventSeq, messageID uint64, eventType messaging.EventType, ts time.Time) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		attrPK:        avS(chatPK(chatID)),
		attrSK:        avS(evtSK(eventSeq)),
		attrMessageID: avN(messageID),
		attrEventType: avN(uint64(eventType)),
		attrTS:        avN(uint64(ts.UnixNano())),
	}
}

// runItem builds the event-log row for a send of n messages, first being the
// batch's first message: one row covering the run of event_seqs
// [first.EventSequence, first.EventSequence+n-1], whose k-th event is the send of
// message first.ID+k. A send takes consecutive message IDs and consecutive
// event_seqs under one counter lock, so the two advance in lockstep through a
// batch and the run is exactly described by its bounds. Only sends form runs;
// an edit or delete names an arbitrary earlier message and is always a row of
// its own.
//
// The row is keyed by the run's LAST event_seq, not its first, so the catch-up
// range read (sk >= evt#<cursor+1>, see GetEventDelta) finds the run holding a
// cursor that lands inside it — a client checkpoints whatever event it last saw
// on the live stream, which can be any message of a batch. The row carries the
// run's other bound, first_event_seq, beside message_id, the message sent at
// that event, so a reader has both ends in the key's own units and the two
// attributes describe the same event; it is written only for a run of more than
// one, so a single send is exactly the row eventItem writes and every row
// written before runs existed already reads as a run of one. ts is the first
// send's; the log does not read it, and every message's own row carries its
// exact timestamp.
func (s *store) runItem(chatID *commonpb.ChatId, first *messaging.Message, n int) map[string]types.AttributeValue {
	item := s.eventItem(chatID, first.EventSequence+uint64(n)-1, first.ID.Value, messaging.EventTypeMessageSent, first.Timestamp)
	if n > 1 {
		item[attrFirstEventSeq] = avN(first.EventSequence)
	}
	return item
}

func messageFromItem(chatID *commonpb.ChatId, item map[string]types.AttributeValue) (*messaging.Message, error) {
	seq, err := seqFromMsgSK(asS(item[attrSK]))
	if err != nil {
		return nil, err
	}
	nanos, err := parseInt(item[attrTS])
	if err != nil {
		return nil, err
	}
	unreadSeq, err := parseN(item[attrUnreadSeq])
	if err != nil {
		return nil, err
	}
	content, err := unmarshalContent(item[attrContent])
	if err != nil {
		return nil, err
	}
	eventSeq, err := parseN(item[attrEventSeq])
	if err != nil {
		return nil, err
	}

	msg := &messaging.Message{
		ChatID:        &commonpb.ChatId{Value: append([]byte(nil), chatID.Value...)},
		ID:            &messagingpb.MessageId{Value: seq},
		Content:       content,
		Timestamp:     time.Unix(0, nanos).UTC(),
		UnreadSeq:     unreadSeq,
		EventSequence: eventSeq,
	}
	if sender := asB(item[attrSenderID]); len(sender) > 0 {
		msg.SenderID = &commonpb.UserId{Value: append([]byte(nil), sender...)}
	}
	// cmid is absent on every message but a client's send, and
	// on one sent before it was written.
	if clientMsgID := asB(item[attrClientMsgID]); len(clientMsgID) > 0 {
		msg.ClientMessageID = &messagingpb.ClientMessageId{Value: append([]byte(nil), clientMsgID...)}
	}
	// last_edited_ts is absent until the message is edited.
	if _, ok := item[attrLastEditedTs]; ok {
		editedNanos, err := parseInt(item[attrLastEditedTs])
		if err != nil {
			return nil, err
		}
		msg.LastEditedTs = time.Unix(0, editedNanos).UTC()
	}
	return msg, nil
}

// pointerAttrs names the attributes on a pointers item that hold one member's
// pointer of one type: its value and last-advanced timestamp, and, for a READ
// pointer alone, its unread_seq record (the unread_seq, and the value it was
// recorded for; both empty for any other type).
type pointerAttrs struct {
	val, ts                 string
	unreadSeq, unreadSeqFor string
}

// pointerKey locates a member's pointer of type t within the chat's partition:
// the item's sk and the attributes on it holding the pointer. A group
// member's pointers are their own ptr#<user> item with fixed attribute names;
// a DM member's share the chat's #ptrs item, with the attributes keyed by the
// member.
func pointerKey(chatID *commonpb.ChatId, userID *commonpb.UserId, t messagingpb.Pointer_Type) (string, pointerAttrs, error) {
	if chat.IsGroupChatID(chatID) {
		attrs, err := memberPointerAttrs(t)
		return pointerSK(userID), attrs, err
	}
	attrs, err := dmPointerAttrs(userID, t)
	return skDmPointers, attrs, err
}

// memberPointerAttrs names the attributes on a group's ptr#<user> item that
// hold a type's pointer. Only StoredPointerTypes are persisted; any other type
// is an error rather than a silent write.
func memberPointerAttrs(t messagingpb.Pointer_Type) (pointerAttrs, error) {
	switch t {
	case messagingpb.Pointer_DELIVERED:
		return pointerAttrs{val: attrDeliveredVal, ts: attrDeliveredTS}, nil
	case messagingpb.Pointer_READ:
		return pointerAttrs{val: attrReadVal, ts: attrReadTS, unreadSeq: attrReadUnreadSeq, unreadSeqFor: attrReadUnreadSeqFor}, nil
	default:
		return pointerAttrs{}, fmt.Errorf("pointer type %s is not stored", t)
	}
}

// dmPointerAttrs names the attributes on a DM's #ptrs item that hold a
// member's pointer of a type: the type's prefixes followed by the member's hex
// ID, the inverse of dmPointersFromItem. Only StoredPointerTypes are
// persisted; any other type is an error rather than a silent write.
func dmPointerAttrs(userID *commonpb.UserId, t messagingpb.Pointer_Type) (pointerAttrs, error) {
	user := hex.EncodeToString(userID.Value)
	switch t {
	case messagingpb.Pointer_DELIVERED:
		return pointerAttrs{val: dmDeliveredValPrefix + user, ts: dmDeliveredTSPrefix + user}, nil
	case messagingpb.Pointer_READ:
		return pointerAttrs{
			val:          dmReadValPrefix + user,
			ts:           dmReadTSPrefix + user,
			unreadSeq:    dmReadUnreadSeqPrefix + user,
			unreadSeqFor: dmReadUnreadSeqForPrefix + user,
		}, nil
	default:
		return pointerAttrs{}, fmt.Errorf("pointer type %s is not stored", t)
	}
}

// pointerFromAttrs rebuilds userID's pointer of type t from the named
// attributes of item, or nil when item carries no such value.
func pointerFromAttrs(item map[string]types.AttributeValue, userID *commonpb.UserId, t messagingpb.Pointer_Type, attrs pointerAttrs) *messagingpb.Pointer {
	valAV, ok := item[attrs.val]
	if !ok {
		return nil
	}
	value, _ := parseN(valAV)
	return messaging.NewPointer(t, userID, value, pointerTS(item[attrs.ts]), pointerUnreadSeq(item, attrs, value))
}

// pointerUnreadSeq returns the unread_seq recorded with a READ pointer now at
// value, or nil when there is none for that value: the type records none, the
// pointer was last advanced before the record was written, or the record was
// made for an earlier value. The last is a writer that moved the value
// without recording (a server from before the record, during a rolling
// deploy or after a rollback): the record it left behind belongs to a message
// the pointer has moved past, so it is not reported until an advance records
// one for the current value.
func pointerUnreadSeq(item map[string]types.AttributeValue, attrs pointerAttrs, value uint64) *uint64 {
	if attrs.unreadSeq == "" {
		return nil
	}
	recordedFor, err := parseN(item[attrs.unreadSeqFor])
	if err != nil || recordedFor != value {
		return nil
	}
	unreadSeq, err := parseN(item[attrs.unreadSeq])
	if err != nil {
		return nil
	}
	return &unreadSeq
}

// userIDFromPointerSK recovers the member from a ptr# item's sk, the inverse
// of pointerSK — the item carries no user attribute of its own, as the
// messages table carries no chat attribute (see chatIDFromPK).
func userIDFromPointerSK(item map[string]types.AttributeValue) *commonpb.UserId {
	id, _ := hex.DecodeString(strings.TrimPrefix(asS(item[attrSK]), ptrPrefix))
	return &commonpb.UserId{Value: id}
}

// memberPointersFromItem rebuilds every pointer a group's ptr#<user> item
// carries.
func memberPointersFromItem(item map[string]types.AttributeValue) []*messagingpb.Pointer {
	userID := userIDFromPointerSK(item)
	pointers := make([]*messagingpb.Pointer, 0, len(messaging.StoredPointerTypes))
	for _, t := range messaging.StoredPointerTypes {
		attrs, err := memberPointerAttrs(t)
		if err != nil {
			continue
		}
		if p := pointerFromAttrs(item, userID, t, attrs); p != nil {
			pointers = append(pointers, p)
		}
	}
	return pointers
}

// dmPointersFromItem rebuilds every pointer a DM's #ptrs item carries, for
// every member on it: each value attribute names its member and type by prefix,
// and the member's other attributes for the type follow from them (see
// dmPointerAttrs). The result is ordered by (member, type) so a read is
// deterministic despite the item's attributes being a map. An empty item (the
// DM has no pointers) yields nil.
func dmPointersFromItem(item map[string]types.AttributeValue) []*messagingpb.Pointer {
	var pointers []*messagingpb.Pointer
	for name := range item {
		var t messagingpb.Pointer_Type
		var user string
		switch {
		case strings.HasPrefix(name, dmDeliveredValPrefix):
			t, user = messagingpb.Pointer_DELIVERED, strings.TrimPrefix(name, dmDeliveredValPrefix)
		case strings.HasPrefix(name, dmReadValPrefix):
			t, user = messagingpb.Pointer_READ, strings.TrimPrefix(name, dmReadValPrefix)
		default:
			continue
		}
		id, err := hex.DecodeString(user)
		if err != nil {
			continue
		}
		userID := &commonpb.UserId{Value: id}
		attrs, err := dmPointerAttrs(userID, t)
		if err != nil {
			continue
		}
		if p := pointerFromAttrs(item, userID, t, attrs); p != nil {
			pointers = append(pointers, p)
		}
	}
	sort.Slice(pointers, func(i, j int) bool {
		if c := bytes.Compare(pointers[i].UserId.Value, pointers[j].UserId.Value); c != 0 {
			return c < 0
		}
		return pointers[i].Type < pointers[j].Type
	})
	return pointers
}

// pointerTS decodes a pointer's last-advanced timestamp. Pointers carried over
// from before ts existed have none; default to now() so the required proto
// field is always populated rather than backfilling.
func pointerTS(av types.AttributeValue) time.Time {
	if nanos, err := parseInt(av); err == nil {
		return time.Unix(0, nanos).UTC()
	}
	return time.Now()
}

func marshalContent(content []*messagingpb.Content) ([]types.AttributeValue, error) {
	blobs := make([]types.AttributeValue, len(content))
	for i, c := range content {
		b, err := proto.Marshal(c)
		if err != nil {
			return nil, err
		}
		blobs[i] = avB(b)
	}
	return blobs, nil
}

func unmarshalContent(av types.AttributeValue) ([]*messagingpb.Content, error) {
	list := asL(av)
	content := make([]*messagingpb.Content, len(list))
	for i, blob := range list {
		c := &messagingpb.Content{}
		if err := proto.Unmarshal(asB(blob), c); err != nil {
			return nil, err
		}
		content[i] = c
	}
	return content, nil
}

// chatIDFromPK recovers a chat ID from an item's pk ("chat#<hex>"), the inverse
// of chatPK. Used for items that carry no chat_id attribute (messages fetched
// across partitions, pointers).
func chatIDFromPK(item map[string]types.AttributeValue) *commonpb.ChatId {
	id, _ := hex.DecodeString(strings.TrimPrefix(asS(item[attrPK]), "chat#"))
	return &commonpb.ChatId{Value: id}
}

func chatPK(chatID *commonpb.ChatId) string { return "chat#" + hex.EncodeToString(chatID.Value) }

func msgSK(seq uint64) string { return fmt.Sprintf("%s%0*d", msgPrefix, seqPadWidth, seq) }

func evtSK(eventSeq uint64) string { return fmt.Sprintf("%s%0*d", evtPrefix, seqPadWidth, eventSeq) }

// eventSeqFromEvtSK recovers an event's sequence number from its sk
// ("evt#<padded event_seq>"), the inverse of evtSK. The zero-padding parses cleanly
// as a base-10 integer.
func eventSeqFromEvtSK(sk string) (uint64, error) {
	padded, ok := strings.CutPrefix(sk, evtPrefix)
	if !ok {
		return 0, fmt.Errorf("unexpected event sk %q", sk)
	}
	return strconv.ParseUint(padded, 10, 64)
}

// seqFromMsgSK recovers a message's sequence number from its sk
// ("msg#<padded seq>"), the inverse of msgSK. The zero-padding parses cleanly as
// a base-10 integer.
func seqFromMsgSK(sk string) (uint64, error) {
	padded, ok := strings.CutPrefix(sk, msgPrefix)
	if !ok {
		return 0, fmt.Errorf("unexpected message sk %q", sk)
	}
	return strconv.ParseUint(padded, 10, 64)
}

// cmidPK keys a message's idempotency marker: a partition of its own per (chat,
// client message ID), so markers spread across the table rather than loading
// the chat's partition (see the messages table above). Both IDs are hex, so the
// '#' between them is unambiguous.
func cmidPK(chatID *commonpb.ChatId, clientMessageID *messagingpb.ClientMessageId) string {
	return cmidPrefix + hex.EncodeToString(chatID.Value) + "#" + hex.EncodeToString(clientMessageID.Value)
}

// markerKey is the primary key of a message's idempotency marker.
func markerKey(chatID *commonpb.ChatId, clientMessageID *messagingpb.ClientMessageId) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{attrPK: avS(cmidPK(chatID, clientMessageID)), attrSK: avS(skMarker)}
}

// pointerSK keys a group member's pointers item within the chat's partition.
func pointerSK(userID *commonpb.UserId) string {
	return ptrPrefix + hex.EncodeToString(userID.Value)
}

func avS(v string) types.AttributeValue { return &types.AttributeValueMemberS{Value: v} }
func avB(v []byte) types.AttributeValue {
	return &types.AttributeValueMemberB{Value: append([]byte(nil), v...)}
}
func avN(v uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatUint(v, 10)}
}

func asS(av types.AttributeValue) string {
	if s, ok := av.(*types.AttributeValueMemberS); ok {
		return s.Value
	}
	return ""
}

func asB(av types.AttributeValue) []byte {
	if b, ok := av.(*types.AttributeValueMemberB); ok {
		return b.Value
	}
	return nil
}

func asL(av types.AttributeValue) []types.AttributeValue {
	if l, ok := av.(*types.AttributeValueMemberL); ok {
		return l.Value
	}
	return nil
}

func parseN(av types.AttributeValue) (uint64, error) {
	n, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		return 0, fmt.Errorf("expected number attribute, got %T", av)
	}
	return strconv.ParseUint(n.Value, 10, 64)
}

func parseInt(av types.AttributeValue) (int64, error) {
	n, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		return 0, fmt.Errorf("expected number attribute, got %T", av)
	}
	return strconv.ParseInt(n.Value, 10, 64)
}

// cancellationReasons extracts the per-item cancellation codes from a
// TransactWriteItems error, if it is a TransactionCanceledException.
func cancellationReasons(err error) ([]string, bool) {
	var tce *types.TransactionCanceledException
	if !errors.As(err, &tce) {
		return nil, false
	}
	codes := make([]string, len(tce.CancellationReasons))
	for i, r := range tce.CancellationReasons {
		codes[i] = aws.ToString(r.Code)
	}
	return codes, true
}

func isRetryable(reasons []string) bool {
	for _, code := range reasons {
		if code == codeConditionalCheckFailed || code == codeTransactionConflict {
			return true
		}
	}
	return false
}

// sampleEntry is one retained reactor in an aggregate's sample: the version that
// added them, when (for display), and their boost total in micro-USD (0 for a
// plain reaction). Boost then version is the sample's order (see
// messaging.ReactorLess).
type sampleEntry struct {
	version uint64
	ts      time.Time
	boost   uint64
}

// aggState is an agg# row as read for a write, or the next state a writer
// intends to commit. exists distinguishes a retained count-0 row (which keeps
// its version) from no row at all. boost is the emoji's boost total in
// micro-USD (messaging.Reaction.BoostUsdMicros); boosterCount how many of
// its reactors are boosted, a stored fact that boosters compares the sample
// against rather than a derivation from how the sample is kept.
type aggState struct {
	exists       bool
	count        uint64
	version      uint64
	boost        uint64
	boosterCount uint64
	sample       map[string]sampleEntry // user hex -> entry, at most MaxStoredSampleReactors
}

// advance is the state after userID reacts: count and version each move by one
// and the reactor joins the sample, evicting the least entry in list order
// when the retained set is full (see evictLeast). The new reactor carries the
// highest version the emoji has seen, so it always outranks every plain entry.
func (a aggState) advance(userID *commonpb.UserId, ts time.Time) aggState {
	next := a.clone()
	next.count++
	next.version++
	next.sample[hex.EncodeToString(userID.Value)] = sampleEntry{version: next.version, ts: ts}
	next.evictLeast()
	return next
}

// boosted is the state after userID's boost of micros lands, taking their
// total from before to before+micros: the version up by one, the emoji's
// total up by micros, the count up by one when the boost adds the reaction
// (existing false), the booster count up by one when before is 0 (their
// first boost), and the booster in the sample at the new total — their
// entry's total set to it if
// they are in it, else inserted at it with their reaction's version and time
// (the new ones when the boost adds it, the add's otherwise) and the least
// entry evicted if that overfills the set. The entry carries the total, not
// the payment: a booster evicted earlier and boosting again comes back at
// everything they have paid, as the memory store's sample does. Since every
// boosted entry outranks every plain one, a plain entry is evicted first
// while there is one; a sample full of bigger boosters evicts the booster,
// which is the order (see messaging.ReactorLess).
func (a aggState) boosted(userID *commonpb.UserId, existing bool, version uint64, ts time.Time, before, micros uint64) aggState {
	userBoost := before + micros
	next := a.clone()
	next.version++
	next.boost += micros
	if !existing {
		next.count++
	}
	if before == 0 {
		next.boosterCount++
	}
	key := hex.EncodeToString(userID.Value)
	entry, inSample := next.sample[key]
	if !inSample {
		entry = sampleEntry{version: version, ts: ts}
	}
	entry.boost = userBoost
	next.sample[key] = entry
	next.evictLeast()
	return next
}

// retract is the state after userID's reaction is removed: count down by one,
// version up by one, and the reactor dropped from the sample if present. The
// sample is not backfilled — see messaging.MaxStoredSampleReactors.
func (a aggState) retract(userID *commonpb.UserId) aggState {
	next := a.clone()
	next.count--
	next.version++
	delete(next.sample, hex.EncodeToString(userID.Value))
	return next
}

// clone copies the state with its own sample map, so a next state never
// mutates the one read.
func (a aggState) clone() aggState {
	next := a
	next.exists = true
	next.sample = make(map[string]sampleEntry, len(a.sample)+1)
	for k, v := range a.sample {
		next.sample[k] = v
	}
	return next
}

// evictLeast restores the sample to MaxStoredSampleReactors after an insert
// pushed it over, dropping the least entry in list order: the least boosted,
// then the lowest version (ties, impossible among real reactors, broken by
// larger key), the order messaging.ReactorLess defines, so the retained set is
// always the list's head and a booster is never evicted while a plain entry
// remains. That is what lets the sample hold every booster of an emoji with
// up to MaxStoredSampleReactors of them; whether it does is not inferred from
// this order but checked against the row's booster count (see boosters).
func (a *aggState) evictLeast() {
	if len(a.sample) <= messaging.MaxStoredSampleReactors {
		return
	}
	var evict string
	var least sampleEntry
	first := true
	for k, v := range a.sample {
		if first || v.boost < least.boost || (v.boost == least.boost && (v.version < least.version || (v.version == least.version && k > evict))) {
			evict, least, first = k, v, false
		}
	}
	delete(a.sample, evict)
}

// boosters is the sample's boosted entries as reactors in list order, and
// whether they are every booster of the emoji: true when there are as many
// as the row's booster count says the emoji has, a stored fact moved in the
// same compare-and-set as the sample, so a booster the sample lacks — one
// evicted by bigger boosters, or one dropped by some future write that
// forgets the count — makes the comparison fail and the head come from the
// index instead. Never true for a sample with none, so a positive total
// with no booster in the sample is not served as an empty head.
func (a aggState) boosters() (head []*messaging.Reactor, complete bool) {
	for userHex, entry := range a.sample {
		if entry.boost == 0 {
			continue
		}
		uid, err := hex.DecodeString(userHex)
		if err != nil {
			continue // sample keys are store-written hex; skip anything malformed
		}
		head = append(head, &messaging.Reactor{
			UserID:         &commonpb.UserId{Value: uid},
			ReactedTs:      entry.ts,
			Version:        entry.version,
			BoostUsdMicros: entry.boost,
		})
	}
	sort.Slice(head, func(i, j int) bool { return messaging.ReactorLess(head[i], head[j]) })
	return head, len(head) > 0 && uint64(len(head)) == a.boosterCount
}

// metaState is a meta# row as read for a write.
type metaState struct {
	exists bool
	types  uint64
}

// reactionState is everything a reaction write inspects before deciding what to
// commit: the emoji's aggregate, the message's type count, and whether the
// caller already holds a reaction row for the emoji.
type reactionState struct {
	agg     aggState
	meta    metaState
	reacted bool
	// reactedAt is the version that added the caller's reaction, reactedTs
	// when, and reactedBoost their boost total on it (0 when plain), all when
	// reacted.
	reactedAt    uint64
	reactedTs    time.Time
	reactedBoost uint64
}

func (s *store) AddReaction(
	ctx context.Context,
	chatID *commonpb.ChatId,
	messageID *messagingpb.MessageId,
	userID *commonpb.UserId,
	emoji string,
	ts time.Time,
) (*messaging.Reaction, bool, bool, error) {
	seq := messageID.Value
	backoff := reactionBackoffBase
	var state reactionState
	needRead := true
	for attempt := 0; ; attempt++ {
		if needRead {
			st, err := s.readReactionState(ctx, chatID, seq, emoji, userID)
			if err != nil {
				return nil, false, false, err
			}
			state, needRead = st, false
		}

		// Idempotent: the user already reacted with this emoji.
		if state.reacted {
			return selfReaction(reactionFromAgg(emoji, state.agg), userID, state.reactedAt, state.reactedTs, state.reactedBoost), false, false, nil
		}

		// Activating a new or emptied emoji must respect the per-message type cap.
		// The meta row is compare-and-set in the same transaction, so the check is
		// exact: a concurrent activation of a different emoji fails this write's
		// condition and it re-decides against the count that won. Re-adding an
		// active emoji never touches the meta row.
		activating := !state.agg.exists || state.agg.count == 0
		if activating && state.meta.types >= messaging.MaxReactionTypesPerMessage {
			return nil, false, true, nil
		}

		next := state.agg.advance(userID, ts)
		items := []types.TransactWriteItem{
			// [0] the reactor row, conditioned so a concurrent identical add loses
			// and is reported as the idempotent no-op it is.
			{Put: &types.Put{
				TableName: aws.String(s.reactorsTable),
				Item: map[string]types.AttributeValue{
					attrPK:           avS(reactorPK(chatID, seq)),
					attrSK:           avS(userSK(userID, emoji)),
					attrReactedTs:    avN(uint64(ts.UnixNano())),
					attrEmojiVersion: avS(emojiVersionKey(emoji, next.version)),
				},
				ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
			}},
			// [1] the aggregate, set to exactly next.
			s.aggregateWrite(chatID, seq, emoji, state.agg, next),
		}
		metaIdx := -1
		if activating {
			// The type count, set to exactly one more.
			metaIdx = len(items)
			items = append(items, s.metaWrite(chatID, seq, state.meta, state.meta.types+1))
		}
		if chat.IsGroupChatID(chatID) {
			// The viewer-keyed copy, groups only (see the table comment).
			// Unconditioned: it exists exactly when the reactor row does, and [0]
			// already decides that.
			items = append(items, types.TransactWriteItem{Put: &types.Put{
				TableName: aws.String(s.selfReactionsTable),
				Item: map[string]types.AttributeValue{
					attrPK:            avS(viewerPK(chatID, userID)),
					attrSK:            avS(seqEmojiSK(seq, emoji)),
					attrSelfVersion:   avN(next.version),
					attrSelfReactedTs: avN(uint64(ts.UnixNano())),
				},
			}})
		}

		if s.beforeReactionWrite != nil {
			s.beforeReactionWrite()
		}
		_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
		if err == nil {
			return selfReaction(reactionFromAgg(emoji, next), userID, next.version, ts, 0), true, false, nil
		}

		retry, err := s.absorbReactionFailure(ctx, err, items, metaIdx, &state, attempt, &backoff)
		if err != nil {
			return nil, false, false, fmt.Errorf("add reaction for chat %s: %w", hex.EncodeToString(chatID.Value), err)
		}
		// A non-activating add carries no meta item, so a cancellation refreshes
		// the aggregate but not the meta row. If the refresh shows the emoji emptied
		// under us (its last reactor left), the retry activates it and must
		// decide the cap against a fresh read: the meta row in hand predates that
		// removal and would refuse a slot it just freed.
		if !activating && state.agg.exists && state.agg.count == 0 {
			retry = retryAfterRead
		}
		needRead = retry == retryAfterRead
	}
}

// A boost (see messaging/boost.go) touches every table a reaction does and one
// more. The message_reaction_boosts table keeps the boost itself: one row per payment,
// keyed by the message (the reactor table's partition key) and the intent ID,
// so the conditional put of that row is the write's idempotency guard — a
// replayed task fails it and reads the state back instead of crediting again.
// The row carries what a history would show (the booster, emoji, amount, USD
// value, time and the version the boost produced) and a local index orders
// it by (emoji, version) for the read that is not built yet; nothing reads
// the table today.
//
// The reactor row moves from the by_version LSI to the by_boost GSI (see
// gsiByBoost): its emoji_version is removed and reactor_version, boost_micros
// and emoji_boost take its place, so GetReactors finds it in the boosted head
// and never in the plain tail. The aggregate row's total and
// sample, the viewer-keyed self row and (when the boost activates the emoji)
// the meta row's type count move in the same transaction, on the same
// compare-and-set terms as an add — except that the type cap is not applied,
// since the money is paid (see the Store contract).

// AddBoost records a boost. See messaging.Store.
func (s *store) AddBoost(
	ctx context.Context,
	chatID *commonpb.ChatId,
	messageID *messagingpb.MessageId,
	userID *commonpb.UserId,
	emoji string,
	boost messaging.BoostInput,
) (*messaging.Reaction, bool, bool, error) {
	if boost.IntentID == nil || len(boost.IntentID.Value) == 0 {
		return nil, false, false, errors.New("boost has no intent id")
	}
	// A boosted row is told from a plain one by its boost attributes, and
	// every reader judges "boosted" by a positive total, so a boost of
	// nothing would write a row neither shape reads right: refused before
	// anything is read (see messaging.ErrBoostEmpty).
	if boost.UsdMicros == 0 {
		return nil, false, false, messaging.ErrBoostEmpty
	}
	if boost.Amount == nil {
		return nil, false, false, errors.New("boost has no amount")
	}
	seq := messageID.Value
	backoff := reactionBackoffBase
	var state reactionState
	needRead := true
	for attempt := 0; ; attempt++ {
		if needRead {
			st, err := s.readReactionState(ctx, chatID, seq, emoji, userID)
			if err != nil {
				return nil, false, false, err
			}
			state, needRead = st, false
		}

		// The reaction's own version and time: the add's when it exists, the
		// boost's when the boost adds it.
		version, ts := state.reactedAt, state.reactedTs
		if !state.reacted {
			version, ts = state.agg.version+1, boost.Ts
		}
		userBoost := state.reactedBoost + boost.UsdMicros
		next := state.agg.boosted(userID, state.reacted, version, ts, state.reactedBoost, boost.UsdMicros)
		activating := !state.reacted && (!state.agg.exists || state.agg.count == 0)

		items := []types.TransactWriteItem{
			// [0] the reactor row: created boosted when absent, else moved to
			// the boosted index with its total raised. Either way it is
			// conditioned on exactly the state read — absence, or presence at
			// the total read — so a concurrent add or boost of the same
			// reaction makes this write lose and re-read.
			s.boostedReactorWrite(chatID, seq, userID, emoji, state, version, ts, userBoost),
			// [1] the aggregate, set to exactly next.
			s.aggregateWrite(chatID, seq, emoji, state.agg, next),
		}
		metaIdx := -1
		if activating {
			// The type count, set to exactly one more. There is no cap check:
			// a boost activates its emoji whatever the count (see the Store
			// contract), and the compare-and-set alone keeps the count exact
			// against a concurrent free add.
			metaIdx = len(items)
			items = append(items, s.metaWrite(chatID, seq, state.meta, state.meta.types+1))
		}
		// The boost record, conditioned on the intent being new: the one
		// item whose failure means a replay rather than a race.
		boostIdx := len(items)
		record, err := s.boostRecordWrite(chatID, seq, userID, emoji, boost, next.version)
		if err != nil {
			return nil, false, false, err
		}
		items = append(items, record)
		if chat.IsGroupChatID(chatID) {
			// The viewer-keyed copy, groups only (see the table comment).
			// Unconditioned: it exists exactly when the reactor row does, and
			// [0] already decides that.
			items = append(items, types.TransactWriteItem{Put: &types.Put{
				TableName: aws.String(s.selfReactionsTable),
				Item: map[string]types.AttributeValue{
					attrPK:            avS(viewerPK(chatID, userID)),
					attrSK:            avS(seqEmojiSK(seq, emoji)),
					attrSelfVersion:   avN(version),
					attrSelfReactedTs: avN(uint64(ts.UnixNano())),
					attrBoostMicros:   avN(userBoost),
				},
			}})
		}

		if s.beforeReactionWrite != nil {
			s.beforeReactionWrite()
		}
		_, err = s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
		if err == nil {
			return selfReaction(reactionFromAgg(emoji, next), userID, version, ts, userBoost), true, !state.reacted, nil
		}

		// A failed boost-record condition is the replay: the payment is
		// already credited, and the answer is the state as it stands. Judged
		// before the race classification, which knows nothing of this item.
		if reasons, ok := cancellationDetails(err); ok && len(reasons) == len(items) && aws.ToString(reasons[boostIdx].Code) == codeConditionalCheckFailed {
			st, err := s.readReactionState(ctx, chatID, seq, emoji, userID)
			if err != nil {
				return nil, false, false, err
			}
			r := reactionFromAgg(emoji, st.agg)
			if st.reacted {
				r = selfReaction(r, userID, st.reactedAt, st.reactedTs, st.reactedBoost)
			}
			return r, false, false, nil
		}

		// A boost's reactor write is never a no-op: a failed [0] means the
		// reaction was added, boosted or removed under us, and the retry
		// re-decides from a fresh read (absorbReactionFailure asks for one)
		// and writes again. absorbReactionFailure exempts that path from the
		// attempt cap, since for an add or remove it ends in a no-op; a boost
		// keeps writing, so every path is capped here, ahead of the absorb
		// and its backoff, which a final failure need not wait out.
		if attempt+1 >= maxReactionAttempts {
			return nil, false, false, fmt.Errorf("add boost for chat %s: %w", hex.EncodeToString(chatID.Value), err)
		}
		retry, err := s.absorbReactionFailure(ctx, err, items, metaIdx, &state, attempt, &backoff)
		if err != nil {
			return nil, false, false, fmt.Errorf("add boost for chat %s: %w", hex.EncodeToString(chatID.Value), err)
		}
		// A non-activating write carries no meta item, so a lost aggregate
		// CAS refreshes the aggregate alone; if that shows the emoji emptied
		// under us, the retry activates it and its meta row must be read
		// afresh (as in AddReaction).
		if !activating && state.agg.exists && state.agg.count == 0 {
			retry = retryAfterRead
		}
		needRead = retry == retryAfterRead
	}
}

// boostedReactorWrite is the reactor row item of a boost: a conditional put
// of a new boosted row when the user has no reaction, else an update that
// raises the total and moves the row from the plain index to the boosted one,
// conditioned on the total read (absent for a plain row).
func (s *store) boostedReactorWrite(chatID *commonpb.ChatId, seq uint64, userID *commonpb.UserId, emoji string, state reactionState, version uint64, ts time.Time, userBoost uint64) types.TransactWriteItem {
	key := map[string]types.AttributeValue{
		attrPK: avS(reactorPK(chatID, seq)),
		attrSK: avS(userSK(userID, emoji)),
	}
	if !state.reacted {
		return types.TransactWriteItem{Put: &types.Put{
			TableName: aws.String(s.reactorsTable),
			Item: map[string]types.AttributeValue{
				attrPK:          key[attrPK],
				attrSK:          key[attrSK],
				attrReactedTs:   avN(uint64(ts.UnixNano())),
				attrReactorVer:  avN(version),
				attrBoostMicros: avN(userBoost),
				attrEmojiBoost:  avS(emojiBoost(emoji, userBoost, version)),
			},
			ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
		}}
	}
	update := &types.Update{
		TableName:        aws.String(s.reactorsTable),
		Key:              key,
		UpdateExpression: aws.String("SET #ver = :ver, #boost = :boost, #key = :key REMOVE #plain"),
		ExpressionAttributeNames: map[string]string{
			"#ver":   attrReactorVer,
			"#boost": attrBoostMicros,
			"#key":   attrEmojiBoost,
			"#plain": attrEmojiVersion,
			"#pk":    attrPK,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":ver":   avN(version),
			":boost": avN(userBoost),
			":key":   avS(emojiBoost(emoji, userBoost, version)),
		},
	}
	if state.reactedBoost == 0 {
		update.ConditionExpression = aws.String("attribute_exists(#pk) AND attribute_not_exists(#boost)")
	} else {
		update.ConditionExpression = aws.String("attribute_exists(#pk) AND #boost = :expected")
		update.ExpressionAttributeValues[":expected"] = avN(state.reactedBoost)
	}
	return types.TransactWriteItem{Update: update}
}

// boostRecordWrite is the message_reaction_boosts row of a boost, conditioned on the
// intent ID being new to the message. The amount is the payment as made,
// exact, so a failure to encode it fails the boost rather than leaving the
// record without it (AddBoost has refused a boost with none before reading).
func (s *store) boostRecordWrite(chatID *commonpb.ChatId, seq uint64, userID *commonpb.UserId, emoji string, boost messaging.BoostInput, version uint64) (types.TransactWriteItem, error) {
	amount, err := proto.Marshal(boost.Amount)
	if err != nil {
		return types.TransactWriteItem{}, fmt.Errorf("encode boost amount: %w", err)
	}
	item := map[string]types.AttributeValue{
		attrPK:              avS(reactorPK(chatID, seq)),
		attrSK:              avS(boostSK(boost.IntentID)),
		attrBoostUser:       &types.AttributeValueMemberB{Value: append([]byte(nil), userID.Value...)},
		attrEmoji:           avS(emoji),
		attrBoostMicros:     avN(boost.UsdMicros),
		attrBoostTs:         avN(uint64(boost.Ts.UnixNano())),
		attrReactionVersion: avN(version),
		attrBoostEmojiVer:   avS(emojiVersionKey(emoji, version)),
	}
	item[attrBoostAmount] = &types.AttributeValueMemberB{Value: amount}
	return types.TransactWriteItem{Put: &types.Put{
		TableName:           aws.String(s.boostsTable),
		Item:                item,
		ConditionExpression: aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
	}}, nil
}

// sampledHead is the page of a boosted head served from the sample: the
// boosters in list order, those strictly after the cursor when paged, at
// most want (0 = every). It is the sample-side twin of queryBoostedReactors.
func sampledHead(boosters []*messaging.Reactor, cursor messaging.ReactorCursor, paged bool, want int) []*messaging.Reactor {
	var head []*messaging.Reactor
	for _, r := range boosters {
		if paged && !messaging.ReactorAfterCursor(cursor, r) {
			continue
		}
		head = append(head, r)
		if want > 0 && len(head) == want {
			break
		}
	}
	return head
}

// queryBoostedReactors reads up to want (0 = every) boosted reactors of an
// emoji, most money first, from the by_boost GSI, resuming strictly below the
// cursor when paged. The emoji leads the index key, so the read is one key
// range with no filter, billed for the rows it returns. It is read only for
// an emoji with more boosters than its sample holds; up to
// MaxStoredSampleReactors of them the sample is the head (see GetReactors). The read is eventually consistent,
// as a GSI's must be (see gsiByBoost).
func (s *store) queryBoostedReactors(ctx context.Context, chatID *commonpb.ChatId, seq uint64, emoji string, cursor messaging.ReactorCursor, paged bool, want int) ([]*messaging.Reactor, error) {
	input := &dynamodb.QueryInput{
		TableName:                aws.String(s.reactorsTable),
		IndexName:                aws.String(gsiByBoost),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK, "#key": attrEmojiBoost},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk": avS(reactorPK(chatID, seq)),
		},
		ScanIndexForward: aws.Bool(false),
	}
	if paged {
		// The cursor resumes strictly below the last key returned, as a key
		// range (a sort key takes one condition, so "below the cursor" is the
		// range from the emoji's floor up to the key just under it), like
		// queryPlainReactors. The key under (micros, version) is (micros,
		// version-1), or for a version of 0 — none a real reactor has, since
		// versions start at 1 — the top of (micros-1).
		hi := ""
		switch {
		case cursor.Version > 0:
			hi = emojiBoost(emoji, cursor.BoostUsdMicros, cursor.Version-1)
		case cursor.BoostUsdMicros > 0:
			hi = emojiBoost(emoji, cursor.BoostUsdMicros-1, math.MaxUint64)
		default:
			return nil, nil // nothing lies below the first key
		}
		input.KeyConditionExpression = aws.String("#pk = :pk AND #key BETWEEN :lo AND :hi")
		input.ExpressionAttributeValues[":lo"] = avS(emojiBoost(emoji, 0, 0))
		input.ExpressionAttributeValues[":hi"] = avS(hi)
	} else {
		input.KeyConditionExpression = aws.String("#pk = :pk AND begins_with(#key, :prefix)")
		input.ExpressionAttributeValues[":prefix"] = avS(emojiHex(emoji) + "#")
	}
	return s.collectReactors(ctx, input, want)
}

// emojiBoost is a boosted reactor row's emoji_boost: the emoji, the zero-padded
// total, then the zero-padded version, so one emoji's boosters sort by what
// they paid and then by reaction order under a common prefix in the GSI.
func emojiBoost(emoji string, micros, version uint64) string {
	return emojiHex(emoji) + "#" + seqPad(micros) + "#" + seqPad(version)
}

// boostSK is a boost row's sk: the intent ID that paid for it.
func boostSK(intentID *commonpb.IntentId) string {
	return boostPrefix + hex.EncodeToString(intentID.Value)
}

func (s *store) RemoveReaction(
	ctx context.Context,
	chatID *commonpb.ChatId,
	messageID *messagingpb.MessageId,
	userID *commonpb.UserId,
	emoji string,
) (*messaging.Reaction, bool, error) {
	seq := messageID.Value
	backoff := reactionBackoffBase
	var state reactionState
	needRead := true
	for attempt := 0; ; attempt++ {
		if needRead {
			st, err := s.readReactionState(ctx, chatID, seq, emoji, userID)
			if err != nil {
				return nil, false, err
			}
			state, needRead = st, false
		}

		// Idempotent: the user didn't react. Reflect the current state, or report
		// a pure no-op when there's no aggregate at all.
		if !state.reacted {
			if state.agg.exists {
				return reactionFromAgg(emoji, state.agg), false, nil
			}
			return nil, false, nil
		}
		// A reactor row exists only alongside its aggregate, and an active
		// aggregate only alongside its message's meta row counting it: all are
		// written in the reactor's transaction and nothing deletes any of them.
		if !state.agg.exists || state.agg.count == 0 || !state.meta.exists || state.meta.types == 0 {
			return nil, false, fmt.Errorf("chat %s message %d emoji %q has a reactor but no active aggregate", hex.EncodeToString(chatID.Value), seq, emoji)
		}
		// A boosted reaction is permanent (see the Store contract). The row's
		// own condition below judges it again at the write, so a boost landing
		// between this read and the transaction makes the removal lose and
		// re-read rather than take the boosted row with it.
		if state.reactedBoost > 0 {
			return nil, false, messaging.ErrReactionBoosted
		}

		next := state.agg.retract(userID)
		items := []types.TransactWriteItem{
			// [0] delete the reactor row; a concurrent identical remove, or a
			// concurrent boost of it, wins the condition and this call re-reads.
			{Delete: &types.Delete{
				TableName: aws.String(s.reactorsTable),
				Key: map[string]types.AttributeValue{
					attrPK: avS(reactorPK(chatID, seq)),
					attrSK: avS(userSK(userID, emoji)),
				},
				ConditionExpression: aws.String(fmt.Sprintf("attribute_exists(%s) AND attribute_not_exists(%s)", attrPK, attrBoostMicros)),
			}},
			// [1] the aggregate, set to exactly next. The row is retained at count
			// 0 so the version survives the emoji being re-added.
			s.aggregateWrite(chatID, seq, emoji, state.agg, next),
		}
		metaIdx := -1
		if next.count == 0 {
			// The last reactor left: the emoji no longer counts toward the cap.
			metaIdx = len(items)
			items = append(items, s.metaWrite(chatID, seq, state.meta, state.meta.types-1))
		}
		if chat.IsGroupChatID(chatID) {
			// The viewer-keyed copy goes with the reactor row (groups only, as
			// on the add).
			items = append(items, types.TransactWriteItem{Delete: &types.Delete{
				TableName: aws.String(s.selfReactionsTable),
				Key: map[string]types.AttributeValue{
					attrPK: avS(viewerPK(chatID, userID)),
					attrSK: avS(seqEmojiSK(seq, emoji)),
				},
			}})
		}

		if s.beforeReactionWrite != nil {
			s.beforeReactionWrite()
		}
		_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
		if err == nil {
			return reactionFromAgg(emoji, next), true, nil
		}

		retry, err := s.absorbReactionFailure(ctx, err, items, metaIdx, &state, attempt, &backoff)
		if err != nil {
			return nil, false, fmt.Errorf("remove reaction for chat %s: %w", hex.EncodeToString(chatID.Value), err)
		}
		needRead = retry == retryAfterRead
	}
}

// reactionRetry says how a cancelled reaction transaction is retried.
type reactionRetry int

const (
	// retryFromState retries against the state in hand, refreshed from what the
	// cancellation returned; no read is needed.
	retryFromState reactionRetry = iota
	// retryAfterRead re-reads the state first: either the reactor row's own
	// condition failed, so a concurrent write landed on the row — for an add
	// or remove an identical one, whose result is the idempotent answer, for
	// a boost any write of it, which the boost then retries on top of — or
	// the transaction collided with another and learned nothing about what
	// it left behind.
	retryAfterRead
)

// absorbReactionFailure classifies a failed reaction transaction and prepares
// the retry, or returns the error when the failure is not one to retry or the
// attempt budget is spent. Cancellation reasons are positional over items: [0]
// is the reactor row, [1] the aggregate, metaIdx (-1 when the write carries
// none) the meta row. Any other item is the viewer-keyed copy, which carries no
// condition and so never fails one, or a boost's ledger row, whose failed
// condition is the replay and is judged by AddBoost before this is called.
//
// A failed [0] condition means a concurrent write landed on the reactor row.
// For an add or remove it was an identical one that won, so the caller
// re-reads and reports the no-op; that is not a retry of the write, so it is
// taken even when the budget is spent. For a boost it was any write of the
// row, and the caller re-reads and writes again on top of it, capping the
// attempts itself (see AddBoost). A failed [1] or meta condition
// means a concurrent writer moved the aggregate or the type count; the failed
// item is returned with the cancellation, so the state is refreshed from it and
// the write retried with no extra read. Losing the write itself to a concurrent
// transaction on the same item surfaces as TransactionConflict: no condition
// was evaluated and no item comes back, and the transaction it collided with
// was all but certainly a write to this emoji's aggregate (every transition on
// the emoji writes it), so the state in hand is stale and a retry from it would
// only fail the version check to learn as much. It re-reads instead, spending
// a batch read rather than a doomed transaction. Every retry waits first (see
// reactionBackoffBase) and they share the attempt budget (see
// maxReactionAttempts).
func (s *store) absorbReactionFailure(ctx context.Context, err error, items []types.TransactWriteItem, metaIdx int, state *reactionState, attempt int, backoff *time.Duration) (reactionRetry, error) {
	reasons, ok := cancellationDetails(err)
	if !ok || len(reasons) != len(items) {
		return 0, err
	}
	codes := make([]string, len(reasons))
	for i, r := range reasons {
		codes[i] = aws.ToString(r.Code)
	}
	metaFailed := metaIdx >= 0 && codes[metaIdx] == codeConditionalCheckFailed

	var retry reactionRetry
	switch {
	case codes[0] == codeConditionalCheckFailed:
		retry = retryAfterRead
	case attempt+1 >= maxReactionAttempts:
		return 0, err
	case codes[1] == codeConditionalCheckFailed || metaFailed:
		if codes[1] == codeConditionalCheckFailed {
			// Nothing deletes an aggregate row, so a failed condition always
			// returns one — whether the loss was a create racing another create
			// (the row now exists) or a stale version.
			if len(reasons[1].Item) == 0 {
				return 0, errors.New("aggregate condition failed without returning the row")
			}
			state.agg = aggStateFromItem(reasons[1].Item)
		}
		if metaFailed {
			if len(reasons[metaIdx].Item) == 0 {
				return 0, errors.New("meta condition failed without returning the row")
			}
			state.meta = metaStateFromItem(reasons[metaIdx].Item)
		}
		retry = retryFromState
	case slices.Contains(codes, codeTransactionConflict):
		retry = retryAfterRead
	default:
		return 0, err
	}

	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-time.After(*backoff + rand.N(*backoff)):
	}
	*backoff = min(2**backoff, reactionBackoffMax)
	return retry, nil
}

// aggregateWrite is the transaction item that sets an emoji's aggregate from
// current to next: a create conditioned on absence when no row exists, else an
// update conditioned on the version read. Either way the row is returned on a
// failed condition so the writer can retry from it.
func (s *store) aggregateWrite(chatID *commonpb.ChatId, seq uint64, emoji string, current, next aggState) types.TransactWriteItem {
	key := map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(aggSK(seq, emoji))}
	if !current.exists {
		return types.TransactWriteItem{Put: &types.Put{
			TableName: aws.String(s.reactionsTable),
			Item: map[string]types.AttributeValue{
				attrPK:              key[attrPK],
				attrSK:              key[attrSK],
				attrEmoji:           avS(emoji),
				attrReactorCount:    avN(next.count),
				attrReactionVersion: avN(next.version),
				attrBoostMicros:     avN(next.boost),
				attrBoosterCount:    avN(next.boosterCount),
				attrSample:          sampleAttr(next.sample),
			},
			ConditionExpression:                 aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
			ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
		}}
	}
	// The emoji is fixed by the key and written once by the create above, so the
	// update sets only what moves (the boost total and booster count are set
	// on every write, so a row from before boosts gains them on its next
	// transition).
	// Attribute names go through placeholders: "sample" is a DynamoDB reserved
	// word, and naming the rest the same way keeps the expression uniform.
	return types.TransactWriteItem{Update: &types.Update{
		TableName:           aws.String(s.reactionsTable),
		Key:                 key,
		UpdateExpression:    aws.String("SET #count = :count, #version = :version, #boost = :boost, #boosters = :boosters, #sample = :sample"),
		ConditionExpression: aws.String("#version = :expected"),
		ExpressionAttributeNames: map[string]string{
			"#count":    attrReactorCount,
			"#version":  attrReactionVersion,
			"#boost":    attrBoostMicros,
			"#boosters": attrBoosterCount,
			"#sample":   attrSample,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":count":    avN(next.count),
			":version":  avN(next.version),
			":boost":    avN(next.boost),
			":boosters": avN(next.boosterCount),
			":sample":   sampleAttr(next.sample),
			":expected": avN(current.version),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	}}
}

// metaWrite is the transaction item that sets a message's active type count from
// current to activeTypes, on the same create-or-compare-and-set terms as
// aggregateWrite.
func (s *store) metaWrite(chatID *commonpb.ChatId, seq uint64, current metaState, activeTypes uint64) types.TransactWriteItem {
	key := map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(metaSK(seq))}
	if !current.exists {
		return types.TransactWriteItem{Put: &types.Put{
			TableName: aws.String(s.reactionsTable),
			Item: map[string]types.AttributeValue{
				attrPK:        key[attrPK],
				attrSK:        key[attrSK],
				attrTypeCount: avN(activeTypes),
			},
			ConditionExpression:                 aws.String(fmt.Sprintf("attribute_not_exists(%s)", attrPK)),
			ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
		}}
	}
	return types.TransactWriteItem{Update: &types.Update{
		TableName:                aws.String(s.reactionsTable),
		Key:                      key,
		UpdateExpression:         aws.String("SET #types = :types"),
		ConditionExpression:      aws.String("#types = :expected"),
		ExpressionAttributeNames: map[string]string{"#types": attrTypeCount},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":types":    avN(activeTypes),
			":expected": avN(current.types),
		},
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	}}
}

// readReactionState fetches, in one strongly consistent batch read spanning both
// tables, the three items a reaction write decides from: the emoji's aggregate
// and the message's meta row (message_reactions) and the caller's own reactor row
// (message_reactors: the version that added it, for a re-add's result, and its
// boost total, which a boost conditions its row update on and a removal
// refuses on).
// Absent keys are simply omitted from the response, so a missing row leaves its
// flag false.
func (s *store) readReactionState(ctx context.Context, chatID *commonpb.ChatId, seq uint64, emoji string, userID *commonpb.UserId) (reactionState, error) {
	aggKey := aggSK(seq, emoji)
	metaKey := metaSK(seq)
	req := map[string]types.KeysAndAttributes{
		s.reactionsTable: {
			Keys: []map[string]types.AttributeValue{
				{attrPK: avS(chatPK(chatID)), attrSK: avS(aggKey)},
				{attrPK: avS(chatPK(chatID)), attrSK: avS(metaKey)},
			},
			ConsistentRead: aws.Bool(true),
		},
		s.reactorsTable: {
			Keys: []map[string]types.AttributeValue{
				{attrPK: avS(reactorPK(chatID, seq)), attrSK: avS(userSK(userID, emoji))},
			},
			ConsistentRead:       aws.Bool(true),
			ProjectionExpression: aws.String(attrSK + ", " + attrEmojiVersion + ", " + attrReactorVer + ", " + attrReactedTs + ", " + attrBoostMicros),
		},
	}

	var state reactionState
	// Drain UnprocessedKeys; a resolved item is retained while a throttled one is
	// retried (as in readSendState).
	for len(req) > 0 {
		resp, err := s.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: req})
		if err != nil {
			return reactionState{}, err
		}
		for _, item := range resp.Responses[s.reactionsTable] {
			switch asS(item[attrSK]) {
			case aggKey:
				state.agg = aggStateFromItem(item)
			case metaKey:
				state.meta = metaStateFromItem(item)
			}
		}
		for _, item := range resp.Responses[s.reactorsTable] {
			r, err := reactorFromItem(item)
			if err != nil {
				return reactionState{}, err
			}
			state.reacted, state.reactedAt, state.reactedTs, state.reactedBoost = true, r.Version, r.ReactedTs, r.BoostUsdMicros
		}
		req = make(map[string]types.KeysAndAttributes)
		for table, unprocessed := range resp.UnprocessedKeys {
			if len(unprocessed.Keys) > 0 {
				req[table] = unprocessed
			}
		}
	}
	return state, nil
}

func (s *store) GetReactionSummary(
	ctx context.Context,
	chatID *commonpb.ChatId,
	messageID *messagingpb.MessageId,
) ([]*messaging.Reaction, error) {
	groups, err := s.reactionsForSeqRange(ctx, chatID, messageID.Value, messageID.Value)
	if err != nil {
		return nil, err
	}
	return groups[messageID.Value], nil
}

func (s *store) GetReactionSummariesByRefs(
	ctx context.Context,
	chatID *commonpb.ChatId,
	messageIDs []*messagingpb.MessageId,
) ([]*messaging.ReactionSummary, error) {
	if len(messageIDs) == 0 {
		return nil, nil
	}
	seqs := sortedSeqs(messageIDs)

	// Query each run's window once; a message with no reactions (or unknown) has
	// no aggregates in the window and is echoed with an empty summary below.
	groups := make(map[uint64][]*messaging.Reaction)
	for _, run := range seqRuns(seqs) {
		window, err := s.reactionsForSeqRange(ctx, chatID, run[0], run[1])
		if err != nil {
			return nil, err
		}
		for seq, reactions := range window {
			groups[seq] = reactions
		}
	}

	out := make([]*messaging.ReactionSummary, 0, len(seqs))
	for _, seq := range seqs {
		out = append(out, &messaging.ReactionSummary{
			MessageID: &messagingpb.MessageId{Value: seq},
			Reactions: groups[seq],
		})
	}
	return out, nil
}

func (s *store) GetReactionSummaries(
	ctx context.Context,
	chatID *commonpb.ChatId,
	opts ...database.QueryOption,
) ([]*messaging.ReactionSummary, error) {
	q := database.ApplyQueryOptions(opts...)
	forward := q.Order != commonpb.QueryOptions_DESC

	limit := q.Limit
	if limit <= 0 {
		limit = database.DefaultQueryOptions().Limit
	}

	// The page spans messages, not just reacted ones, so a message with no
	// reactions is returned with an empty summary rather than skipped. Message IDs
	// are a gapless per-chat sequence (1..lastSeq), so the page is a contiguous
	// window of IDs; lastSeq (the counter row, one small read) bounds it. The
	// alternative — paging the messages table — would read full message rows just
	// to recover their IDs.
	lastSeq, err := s.lastMessageSeq(ctx, chatID)
	if err != nil {
		return nil, err
	}
	if lastSeq == 0 {
		return nil, nil // no messages in the chat
	}

	// Resolve the page to a contiguous message-ID window [lo, hi], clamped to the
	// sequence and resuming strictly past the cursor in the requested order.
	cursor, hasCursor := messaging.IDFromPageToken(q.PagingToken)
	var lo, hi uint64
	if forward {
		lo = 1
		if hasCursor {
			lo = cursor + 1
		}
		if lo > lastSeq {
			return nil, nil // cursor at or past the head
		}
		hi = lastSeq
		if span := lo + uint64(limit) - 1; span < hi {
			hi = span
		}
	} else {
		hi = lastSeq
		if hasCursor {
			if cursor <= 1 {
				return nil, nil // cursor at or before the tail
			}
			hi = cursor - 1
		}
		lo = 1
		if hi > uint64(limit) {
			lo = hi - uint64(limit) + 1
		}
	}

	// One agg# range query over the window; a message with no reactions simply has
	// no group, and is emitted below as an empty summary.
	groups, err := s.reactionsForSeqRange(ctx, chatID, lo, hi)
	if err != nil {
		return nil, err
	}

	result := make([]*messaging.ReactionSummary, 0, hi-lo+1)
	emit := func(seq uint64) {
		result = append(result, &messaging.ReactionSummary{
			MessageID: &messagingpb.MessageId{Value: seq},
			Reactions: groups[seq], // nil/empty when the message has no reactions
		})
	}
	if forward {
		for seq := lo; seq <= hi; seq++ {
			emit(seq)
		}
	} else {
		for seq := hi; seq >= lo; seq-- {
			emit(seq)
		}
	}
	return result, nil
}

// lastMessageSeq returns the chat's highest assigned message seq from the counter
// row, or 0 when the chat has no messages yet. Message IDs are gapless, so this
// bounds the message-ID space at 1..lastSeq.
func (s *store) lastMessageSeq(ctx context.Context, chatID *commonpb.ChatId) (uint64, error) {
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:            aws.String(s.messagesTable),
		Key:                  map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(skCounter)},
		ProjectionExpression: aws.String(attrLastSeq),
		ConsistentRead:       aws.Bool(true),
	})
	if err != nil {
		return 0, err
	}
	if len(out.Item) == 0 {
		return 0, nil
	}
	return parseN(out.Item[attrLastSeq])
}

// reactionsForSeqRange returns the active emoji aggregates for message seqs in
// the contiguous window [lo, hi], grouped by seq and ordered by emoji within each
// group, via one agg# range query. Every seq in the window is a real message (the
// sequence is gapless), so any aggregate the query returns belongs to the page.
// Messages with no reactions are absent from the returned map; so is any emoji
// retained at count 0 for its version. The meta# rows share the partition but not
// the prefix, so the range never sees them.
//
// The read is strongly consistent (see messaging.Store.GetReactionSummary for
// the client-facing reason). It is the one reaction read whose volume follows
// viewers × pages rather than reactions, and it lands on the chat partition
// that takes every aggregate CAS, so the doubled RCU of a strong read is spent
// here of all places; on a typical page (a few agg# rows) that is a couple of
// units. Should a hot chat's partition ever throttle, the lever is to keep the
// single-message and by-refs reads strong — the refresh after a reaction —
// and let only the paged history walk go eventual, where the version
// watermark already makes a lagging count harmless.
func (s *store) reactionsForSeqRange(ctx context.Context, chatID *commonpb.ChatId, lo, hi uint64) (map[uint64][]*messaging.Reaction, error) {
	groups := make(map[uint64][]*messaging.Reaction)
	from := aggPrefix + seqPad(lo) + "#"
	to := aggPrefix + seqPad(hi) + "#~"
	var startKey map[string]types.AttributeValue
	for {
		out, err := s.client.Query(ctx, &dynamodb.QueryInput{
			TableName:              aws.String(s.reactionsTable),
			KeyConditionExpression: aws.String(fmt.Sprintf("%s = :pk AND %s BETWEEN :from AND :to", attrPK, attrSK)),
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":pk":   avS(chatPK(chatID)),
				":from": avS(from),
				":to":   avS(to),
			},
			ConsistentRead:    aws.Bool(true),
			ExclusiveStartKey: startKey,
		})
		if err != nil {
			return nil, err
		}
		for _, item := range out.Items {
			agg := aggStateFromItem(item)
			if agg.count == 0 {
				continue // inactive emoji aggregate, retained only for its version
			}
			seq, err := seqFromAggSK(asS(item[attrSK]))
			if err != nil {
				return nil, err
			}
			groups[seq] = append(groups[seq], reactionFromAgg(asS(item[attrEmoji]), agg))
		}
		if len(out.LastEvaluatedKey) == 0 {
			break
		}
		startKey = out.LastEvaluatedKey
	}

	for seq := range groups {
		reactions := groups[seq]
		sort.Slice(reactions, func(i, j int) bool { return reactions[i].Emoji < reactions[j].Emoji })
		groups[seq] = reactions
	}
	return groups, nil
}

func (s *store) GetSelfReactions(
	ctx context.Context,
	chatID *commonpb.ChatId,
	userID *commonpb.UserId,
	messageIDs []*messagingpb.MessageId,
) ([]messaging.SelfReaction, error) {
	// A DM writes no viewer-keyed rows (see the table comment), so a DM read
	// here would answer "nothing" for a viewer who did react. Refuse it rather
	// than mislead: the caller owns the DM overlay.
	if !chat.IsGroupChatID(chatID) {
		return nil, messaging.ErrSelfReactionsGroupOnly
	}
	seqs := sortedSeqs(messageIDs)
	if len(seqs) == 0 {
		return nil, nil
	}
	wanted := make(map[uint64]struct{}, len(seqs))
	for _, seq := range seqs {
		wanted[seq] = struct{}{}
	}

	// One strongly consistent range query on the viewer's partition per run of
	// message IDs, the same grouping as the aggregate read (see
	// maxSummaryRefGap). A run's window can cover IDs nobody asked about; the
	// rows are tiny and the viewer's own, so reading past them is cheap, but
	// they are filtered out so the answer is exactly the messages requested.
	var present []messaging.SelfReaction
	for _, run := range seqRuns(seqs) {
		var startKey map[string]types.AttributeValue
		for {
			out, err := s.client.Query(ctx, &dynamodb.QueryInput{
				TableName:              aws.String(s.selfReactionsTable),
				KeyConditionExpression: aws.String(fmt.Sprintf("%s = :pk AND %s BETWEEN :from AND :to", attrPK, attrSK)),
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":pk":   avS(viewerPK(chatID, userID)),
					":from": avS(seqPad(run[0]) + "#"),
					":to":   avS(seqPad(run[1]) + "#~"),
				},
				ConsistentRead:    aws.Bool(true),
				ExclusiveStartKey: startKey,
			})
			if err != nil {
				return nil, err
			}
			for _, item := range out.Items {
				seq, emoji, err := seqEmojiFromSK(asS(item[attrSK]))
				if err != nil {
					return nil, err
				}
				if _, ok := wanted[seq]; !ok {
					continue
				}
				version, err := parseN(item[attrSelfVersion])
				if err != nil {
					return nil, err
				}
				nanos, err := parseInt(item[attrSelfReactedTs])
				if err != nil {
					return nil, err
				}
				boost, _ := parseN(item[attrBoostMicros]) // absent on a plain reaction's row
				present = append(present, messaging.SelfReaction{
					MessageID:      &messagingpb.MessageId{Value: seq},
					Emoji:          emoji,
					Version:        version,
					ReactedTs:      time.Unix(0, nanos).UTC(),
					BoostUsdMicros: boost,
				})
			}
			if len(out.LastEvaluatedKey) == 0 {
				break
			}
			startKey = out.LastEvaluatedKey
		}
	}
	return present, nil
}

// sortedSeqs is the message IDs as sorted, deduplicated seqs.
func sortedSeqs(messageIDs []*messagingpb.MessageId) []uint64 {
	seqs := make([]uint64, 0, len(messageIDs))
	for _, id := range messageIDs {
		seqs = append(seqs, id.Value)
	}
	slices.Sort(seqs)
	return slices.Compact(seqs)
}

// seqRuns groups sorted seqs into [lo, hi] windows in which no two neighbours
// are further apart than maxSummaryRefGap, so each window is one range query
// that reads no long stretch nobody asked for.
func seqRuns(seqs []uint64) [][2]uint64 {
	var runs [][2]uint64
	for start := 0; start < len(seqs); {
		end := start
		for end+1 < len(seqs) && seqs[end+1]-seqs[end] <= maxSummaryRefGap {
			end++
		}
		runs = append(runs, [2]uint64{seqs[start], seqs[end]})
		start = end + 1
	}
	return runs
}

func (s *store) GetReactors(
	ctx context.Context,
	chatID *commonpb.ChatId,
	messageID *messagingpb.MessageId,
	emoji string,
	opts ...database.QueryOption,
) ([]*messaging.Reactor, uint64, bool, error) {
	seq := messageID.Value
	q := database.ApplyQueryOptions(opts...)

	// The version first, then the page, so the page is never older than the
	// version reported with it (see the Store contract). An emoji with no
	// reactors has no rows to page.
	agg, err := s.getAggregate(ctx, chatID, seq, emoji)
	if err != nil {
		return nil, 0, false, err
	}
	if agg.count == 0 {
		return nil, agg.version, false, nil
	}

	// The list is read in two phases: the boosted head, most money first,
	// then the plain tail, newest first, from the by_version LSI. The cursor
	// says which phase it is in — a boosted reactor's cursor carries their
	// total, a plain one's does not — and the head is skipped entirely once
	// the cursor is in the tail, and when the emoji's total is 0: every
	// boosted row holds a positive total (AddBoost refuses a boost of
	// nothing) and moves with the aggregate's in one transaction, so a zero
	// total read strongly consistently above means no boosted rows.
	//
	// The head comes from the aggregate's sample while that holds every
	// booster, judged against the row's booster count (see boosters): the
	// sample was read strongly consistently with the version just above, so
	// the head is exact, costs no second read, and a booster is on the list
	// the moment their boost commits — which matters, since the BOOSTED
	// update reaches their own client first and a refetch follows. Only an
	// emoji with more boosters than the sample holds (past
	// MaxStoredSampleReactors) reads the head from the by_boost GSI (see
	// gsiByBoost), which may trail a boost by a moment.
	// Both sources yield the same order under the same cursor, so a client
	// paging the head as it crosses that size continues without a gap or
	// repeat, as far as the index has caught up. Every boosted reactor
	// precedes every plain one, so the phases concatenate into one list.
	// Over-fetch one row beyond the page so hasMore is exact: DynamoDB sets
	// LastEvaluatedKey whenever a query stops at Limit, even on the last
	// matching row, so the key alone can't tell "exactly a page" from "more
	// remain".
	want := 0
	if q.Limit > 0 {
		want = q.Limit + 1
	}
	cursor, paged := messaging.ReactorFromPageToken(q.PagingToken)

	var reactors []*messaging.Reactor
	if agg.boost > 0 && (!paged || cursor.BoostUsdMicros > 0) {
		if head, complete := agg.boosters(); complete {
			reactors = sampledHead(head, cursor, paged, want)
		} else {
			head, err := s.queryBoostedReactors(ctx, chatID, seq, emoji, cursor, paged, want)
			if err != nil {
				return nil, 0, false, err
			}
			reactors = head
		}
		// The head continues into the tail from its top, so the cursor for
		// the tail's read is none.
		paged = false
	}
	if want == 0 || len(reactors) < want {
		remaining := 0
		if want > 0 {
			remaining = want - len(reactors)
		}
		tail, err := s.queryPlainReactors(ctx, chatID, seq, emoji, cursor, paged, remaining)
		if err != nil {
			return nil, 0, false, err
		}
		reactors = append(reactors, tail...)
	}

	// Trim the over-fetched row and report hasMore. The dropped row isn't lost:
	// the caller resumes from the last returned reactor, so it leads the next
	// page.
	var hasMore bool
	if want > 0 && len(reactors) >= want {
		hasMore = true
		reactors = reactors[:q.Limit]
	}
	return reactors, agg.version, hasMore, nil
}

// queryPlainReactors reads up to want (0 = every) plain reactors of an emoji
// in reaction order, newest first, from the by_version LSI under a strongly
// consistent read, resuming strictly below the cursor's version when paged.
// The LSI holds plain rows alone (a boosted row carries no emoji_version), so
// no filter is needed and every row read is returned.
func (s *store) queryPlainReactors(ctx context.Context, chatID *commonpb.ChatId, seq uint64, emoji string, cursor messaging.ReactorCursor, paged bool, want int) ([]*messaging.Reactor, error) {
	input := &dynamodb.QueryInput{
		TableName:                aws.String(s.reactorsTable),
		IndexName:                aws.String(lsiByVersion),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK, "#version": attrEmojiVersion},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk": avS(reactorPK(chatID, seq)),
		},
		ScanIndexForward: aws.Bool(false),
		ConsistentRead:   aws.Bool(true),
	}
	if paged {
		if cursor.Version <= 1 {
			return nil, nil // nothing lies below the first version
		}
		// The cursor resumes strictly below the last version returned,
		// expressed as a key range rather than an ExclusiveStartKey so the
		// token need carry nothing but the cursor.
		input.KeyConditionExpression = aws.String("#pk = :pk AND #version BETWEEN :lo AND :hi")
		input.ExpressionAttributeValues[":lo"] = avS(emojiVersionKey(emoji, 0))
		input.ExpressionAttributeValues[":hi"] = avS(emojiVersionKey(emoji, cursor.Version-1))
	} else {
		input.KeyConditionExpression = aws.String("#pk = :pk AND begins_with(#version, :prefix)")
		input.ExpressionAttributeValues[":prefix"] = avS(emojiHex(emoji) + "#")
	}
	return s.collectReactors(ctx, input, want)
}

// collectReactors runs a reactor query until it has want rows (0 = every row)
// or the index is exhausted, following LastEvaluatedKey, and decodes them.
// Limit is applied per request and a request may still stop short of it (at
// the 1 MB page bound), so one that returns fewer than want is followed by
// another. Neither reactor query carries a filter: both are key ranges.
func (s *store) collectReactors(ctx context.Context, input *dynamodb.QueryInput, want int) ([]*messaging.Reactor, error) {
	var reactors []*messaging.Reactor
	for {
		if s.onReactorQuery != nil {
			s.onReactorQuery(aws.ToString(input.IndexName))
		}
		if want > 0 {
			input.Limit = aws.Int32(int32(want - len(reactors)))
		}
		out, err := s.client.Query(ctx, input)
		if err != nil {
			return nil, err
		}
		for _, item := range out.Items {
			r, err := reactorFromItem(item)
			if err != nil {
				return nil, err
			}
			reactors = append(reactors, r)
		}
		if len(out.LastEvaluatedKey) == 0 || (want > 0 && len(reactors) >= want) {
			return reactors, nil
		}
		input.ExclusiveStartKey = out.LastEvaluatedKey
	}
}

// getAggregate reads an emoji's agg# row with a strongly consistent read. The
// zero aggState (exists false) is returned when there is no row.
func (s *store) getAggregate(ctx context.Context, chatID *commonpb.ChatId, seq uint64, emoji string) (aggState, error) {
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(s.reactionsTable),
		Key:            map[string]types.AttributeValue{attrPK: avS(chatPK(chatID)), attrSK: avS(aggSK(seq, emoji))},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return aggState{}, err
	}
	if len(out.Item) == 0 {
		return aggState{}, nil
	}
	return aggStateFromItem(out.Item), nil
}

// aggStateFromItem decodes an agg# row. Malformed numbers decode as zero: the
// store writes every attribute itself, so this is defensive, not a code path.
func aggStateFromItem(item map[string]types.AttributeValue) aggState {
	count, _ := parseN(item[attrReactorCount])
	version, _ := parseN(item[attrReactionVersion])
	boost, _ := parseN(item[attrBoostMicros])     // absent on a row from before boosts
	boosters, _ := parseN(item[attrBoosterCount]) // likewise
	return aggState{exists: true, count: count, version: version, boost: boost, boosterCount: boosters, sample: parseSampleMap(item[attrSample])}
}

func metaStateFromItem(item map[string]types.AttributeValue) metaState {
	activeTypes, _ := parseN(item[attrTypeCount])
	return metaState{exists: true, types: activeTypes}
}

// reactionFromAgg projects an aggregate onto a Reaction. The surfaced sample is
// the first MaxSampleReactors of the retained set in list order — the top
// boosters, then the most recent plain reactors (see
// messaging.SampleFromReactors). The per-viewer Self is left nil for
// the server to overlay.
func reactionFromAgg(emoji string, agg aggState) *messaging.Reaction {
	reactors := make([]*messaging.Reactor, 0, len(agg.sample))
	for userHex, entry := range agg.sample {
		uid, err := hex.DecodeString(userHex)
		if err != nil {
			continue // sample keys are store-written hex; skip anything malformed
		}
		reactors = append(reactors, &messaging.Reactor{
			UserID:         &commonpb.UserId{Value: uid},
			ReactedTs:      entry.ts,
			Version:        entry.version,
			BoostUsdMicros: entry.boost,
		})
	}
	return &messaging.Reaction{
		Emoji:          emoji,
		Count:          agg.count,
		Version:        agg.version,
		BoostUsdMicros: agg.boost,
		SampleReactors: messaging.SampleFromReactors(reactors),
	}
}

// sampleAttr encodes a sample as the agg# row's map attribute: user hex -> {
// version: added at, ts: reacted nanos, boost: the user's total in micro-USD,
// written only when positive }.
func sampleAttr(sample map[string]sampleEntry) types.AttributeValue {
	m := make(map[string]types.AttributeValue, len(sample))
	for userHex, entry := range sample {
		fields := map[string]types.AttributeValue{
			attrSampleVersion: avN(entry.version),
			attrSampleTs:      avN(uint64(entry.ts.UnixNano())),
		}
		if entry.boost > 0 {
			fields[attrSampleBoost] = avN(entry.boost)
		}
		m[userHex] = &types.AttributeValueMemberM{Value: fields}
	}
	return &types.AttributeValueMemberM{Value: m}
}

// parseSampleMap decodes an agg# row's sample attribute, the inverse of
// sampleAttr. A missing or non-map attribute yields an empty sample.
func parseSampleMap(av types.AttributeValue) map[string]sampleEntry {
	out := make(map[string]sampleEntry)
	m, ok := av.(*types.AttributeValueMemberM)
	if !ok {
		return out
	}
	for userHex, v := range m.Value {
		entry, ok := v.(*types.AttributeValueMemberM)
		if !ok {
			continue
		}
		version, _ := parseN(entry.Value[attrSampleVersion])
		nanos, _ := parseInt(entry.Value[attrSampleTs])
		boost, _ := parseN(entry.Value[attrSampleBoost]) // absent on a plain entry
		out[userHex] = sampleEntry{version: version, ts: time.Unix(0, nanos).UTC(), boost: boost}
	}
	return out
}

// reactorFromItem decodes a reactor row (or either index's projection): the
// user from the sort key, the version from emoji_version on a plain row or
// reactor_version on a boosted one, the display timestamp, and the boost total
// (absent on a plain row).
func reactorFromItem(item map[string]types.AttributeValue) (*messaging.Reactor, error) {
	userID, err := userIDFromUserSK(asS(item[attrSK]))
	if err != nil {
		return nil, err
	}
	var version uint64
	if _, boosted := item[attrReactorVer]; boosted {
		if version, err = parseN(item[attrReactorVer]); err != nil {
			return nil, err
		}
	} else if version, err = versionFromEmojiVersionKey(asS(item[attrEmojiVersion])); err != nil {
		return nil, err
	}
	nanos, _ := parseInt(item[attrReactedTs])
	boost, _ := parseN(item[attrBoostMicros])
	return &messaging.Reactor{
		UserID:         userID,
		ReactedTs:      time.Unix(0, nanos).UTC(),
		Version:        version,
		BoostUsdMicros: boost,
	}, nil
}

// cancellationDetails extracts the per-item cancellation reasons — code and, when
// the write asked for it, the item that failed its condition — from a
// TransactWriteItems error, if it is a TransactionCanceledException.
func cancellationDetails(err error) ([]types.CancellationReason, bool) {
	var tce *types.TransactionCanceledException
	if !errors.As(err, &tce) {
		return nil, false
	}
	return tce.CancellationReasons, true
}

func aggSK(seq uint64, emoji string) string { return aggPrefix + seqPad(seq) + "#" + emojiHex(emoji) }

func metaSK(seq uint64) string { return metaPrefix + seqPad(seq) }

// reactorPK keys a message's partition in message_reactors: the chat's key
// extended by the message seq, so no two messages share an item collection.
func reactorPK(chatID *commonpb.ChatId, seq uint64) string { return chatPK(chatID) + "#" + seqPad(seq) }

func userSK(userID *commonpb.UserId, emoji string) string {
	return userPrefix + hex.EncodeToString(userID.Value) + "#" + emojiHex(emoji)
}

// viewerPK keys a viewer's partition in message_self_reactions: the chat's key
// extended by the user, so one partition holds a user's reactions in a chat.
func viewerPK(chatID *commonpb.ChatId, userID *commonpb.UserId) string {
	return chatPK(chatID) + "#" + hex.EncodeToString(userID.Value)
}

// seqEmojiSK is a self-reaction row's sk: the padded message seq then the
// emoji, so a viewer's rows sort by message and a window of messages is a key
// range.
func seqEmojiSK(seq uint64, emoji string) string {
	return seqPad(seq) + "#" + emojiHex(emoji)
}

// seqEmojiFromSK recovers the message seq and emoji from a self-reaction sk.
func seqEmojiFromSK(sk string) (uint64, string, error) {
	padded, emojiHex, ok := strings.Cut(sk, "#")
	if !ok {
		return 0, "", fmt.Errorf("unexpected self-reaction sk %q", sk)
	}
	seq, err := strconv.ParseUint(padded, 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("unexpected self-reaction sk %q: %w", sk, err)
	}
	emoji, err := hex.DecodeString(emojiHex)
	if err != nil {
		return 0, "", fmt.Errorf("unexpected self-reaction sk %q: %w", sk, err)
	}
	return seq, string(emoji), nil
}

// selfReaction marks an AddReaction or AddBoost result as the reactor's own
// view: their own entry, at the version that added their reaction, when, and
// with their boost total.
func selfReaction(r *messaging.Reaction, userID *commonpb.UserId, addedAt uint64, reactedTs time.Time, boost uint64) *messaging.Reaction {
	r.Self = &messaging.Reactor{
		UserID:         &commonpb.UserId{Value: append([]byte(nil), userID.Value...)},
		ReactedTs:      reactedTs,
		Version:        addedAt,
		BoostUsdMicros: boost,
	}
	return r
}

// emojiVersionKey is a reactor row's emoji_version: the emoji then the zero-padded version
// that added the reactor, so one emoji's rows sort by version under a common
// prefix in the LSI.
func emojiVersionKey(emoji string, version uint64) string {
	return emojiHex(emoji) + "#" + seqPad(version)
}

func emojiHex(emoji string) string { return hex.EncodeToString([]byte(emoji)) }

func seqPad(seq uint64) string { return fmt.Sprintf("%0*d", seqPadWidth, seq) }

// seqFromAggSK recovers a message's sequence number from an aggregate sk
// ("agg#<padded seq>#<emoji hex>").
func seqFromAggSK(sk string) (uint64, error) {
	rest, ok := strings.CutPrefix(sk, aggPrefix)
	if !ok {
		return 0, fmt.Errorf("unexpected agg sk %q", sk)
	}
	padded, _, ok := strings.Cut(rest, "#")
	if !ok {
		return 0, fmt.Errorf("unexpected agg sk %q", sk)
	}
	return strconv.ParseUint(padded, 10, 64)
}

// userIDFromUserSK recovers the reactor from a reactor row's sk
// ("user#<user hex>#<emoji hex>").
func userIDFromUserSK(sk string) (*commonpb.UserId, error) {
	rest, ok := strings.CutPrefix(sk, userPrefix)
	if !ok {
		return nil, fmt.Errorf("unexpected reactor sk %q", sk)
	}
	userHex, _, ok := strings.Cut(rest, "#")
	if !ok {
		return nil, fmt.Errorf("unexpected reactor sk %q", sk)
	}
	id, err := hex.DecodeString(userHex)
	if err != nil {
		return nil, fmt.Errorf("unexpected reactor sk %q: %w", sk, err)
	}
	return &commonpb.UserId{Value: id}, nil
}

// versionFromEmojiVersionKey recovers the version from a reactor row's emoji_version
// ("<emoji hex>#<padded version>").
func versionFromEmojiVersionKey(key string) (uint64, error) {
	_, padded, ok := strings.Cut(key, "#")
	if !ok {
		return 0, fmt.Errorf("unexpected emoji version key %q", key)
	}
	return strconv.ParseUint(padded, 10, 64)
}
