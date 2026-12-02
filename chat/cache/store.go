package cache

import (
	"context"
	"time"

	"github.com/ReneKroon/ttlcache"

	blobpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/blob/v1"
	chatpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/chat/v1"
	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	messagingpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/messaging/v1"

	"github.com/code-payments/flipcash2-server/chat"
)

// Cache wraps a chat.Store, caching what is fixed at a chat's creation and so
// can never go stale: DM membership checks, a DM's member list, a DM's opening
// intent (see GetDmOpeningIntentID), and a private group's rules read (its
// creator and privacy; see GetGroupRules). A public group's rules are not
// held, since an edit may change them. A DM's membership never changes, so a
// confirmed DM member, and the DM's member pair, are safe to cache. Group
// membership is mutable — and can be mutated by other processes, which this
// cache can never observe — so group membership checks and member lists always
// defer to the backing store. (Above the store, chat.Access remembers a
// positive group membership for a few seconds on its Reads view, for reads of
// a chat's content alone; see chat.Access. Nothing here does.) The rest of the
// store is passed straight through, viewer state (archives and restrictions
// included), activity reads, key envelopes, invites and pins included: a
// user's state is theirs, or their group creator's, to change at any time, a
// group's recent senders change with every send, and both reads are already
// one strongly consistent query, so nothing of either is held.
//
// One thing is held that is not fixed at creation: a lower bound on each
// activity record, so a throttled send costs no store request (see
// RecordSend). It can be out of date but never wrong in the direction that
// matters, because the record only moves forward.
//
// Nothing is held for the life of the process. What is fixed at creation is
// never stale, but a process sees every chat its users touch, so each of
// those entries is dropped once it has gone unread for idleTTL, which bounds
// the cache by what is in use rather than by everything ever read. An entry
// that is dropped costs its next read one store request, and is held again
// from it.
type Cache struct {
	db                chat.Store
	memberCache       *ttlcache.Cache
	dmMembersCache    *ttlcache.Cache
	openingCache      *ttlcache.Cache
	rulesCache        *ttlcache.Cache
	sendActivityCache *ttlcache.Cache
}

// idleTTL is how long an entry fixed at creation is held after its last read
// (see Cache).
const idleTTL = time.Hour

func NewInCache(db chat.Store) chat.Store {
	sendActivityCache := ttlcache.NewCache()
	// An entry stops being able to answer a send once its interval is up, so
	// it lives that long from when it was recorded and no longer, however
	// often it is read.
	sendActivityCache.SkipTtlExtensionOnHit(true)
	return &Cache{
		db:                db,
		memberCache:       newIdleCache(),
		dmMembersCache:    newIdleCache(),
		openingCache:      newIdleCache(),
		rulesCache:        newIdleCache(),
		sendActivityCache: sendActivityCache,
	}
}

// newIdleCache returns a cache whose entries are dropped once unread for
// idleTTL; a read extends an entry's life (see Cache).
func newIdleCache() *ttlcache.Cache {
	c := ttlcache.NewCache()
	c.SetTTL(idleTTL)
	return c
}

func (c *Cache) PutChat(ctx context.Context, ch *chat.Chat) error {
	return c.db.PutChat(ctx, ch)
}

// PutPrivateGroup passes through. Nothing it writes is held here before it
// is read: a group's rules are cached only on a successful read, which a
// group not yet created never has, and membership and key envelopes are
// never cached.
func (c *Cache) PutPrivateGroup(ctx context.Context, ch *chat.Chat, envelopes []chat.MemberKeyEnvelope) error {
	return c.db.PutPrivateGroup(ctx, ch, envelopes)
}

func (c *Cache) AddGroupMembers(ctx context.Context, chatID *commonpb.ChatId, userIDs []*commonpb.UserId) (bool, chat.RosterSummary, error) {
	return c.db.AddGroupMembers(ctx, chatID, userIDs)
}

func (c *Cache) GetGroupMembersByID(ctx context.Context, chatID *commonpb.ChatId, userIDs []*commonpb.UserId) (map[string]chat.GroupMember, error) {
	return c.db.GetGroupMembersByID(ctx, chatID, userIDs)
}

func (c *Cache) RemoveGroupMember(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, discardKeyEnvelope bool) (bool, chat.RosterSummary, error) {
	return c.db.RemoveGroupMember(ctx, chatID, userID, discardKeyEnvelope)
}

func (c *Cache) SetGroupPicture(ctx context.Context, chatID *commonpb.ChatId, blobID *blobpb.BlobId) error {
	return c.db.SetGroupPicture(ctx, chatID, blobID)
}

func (c *Cache) EditGroup(ctx context.Context, chatID *commonpb.ChatId, edit chat.GroupEdit) error {
	return c.db.EditGroup(ctx, chatID, edit)
}

func (c *Cache) GetChatByID(ctx context.Context, chatID *commonpb.ChatId) (*chat.Chat, error) {
	return c.db.GetChatByID(ctx, chatID)
}

// GetDmOpeningIntentID holds a DM's opening intent once read. It is read by
// the task of every DM payment but the one that creates the DM, and it never
// changes once the DM exists: only the put that creates a DM writes it, and a
// DM is never deleted. So both answers are held, a recorded intent and none
// (a DM created before opening intents were recorded never gains one).
// Errors, ErrChatNotFound included, since the DM may be created later, are not
// held. The caller gets its own copy, so the held ID is never mutated through
// a result.
func (c *Cache) GetDmOpeningIntentID(ctx context.Context, chatID *commonpb.ChatId) (*commonpb.IntentId, error) {
	key := string(chatID.Value)
	if cached, ok := c.openingCache.Get(key); ok {
		return copyIntentID(cached.(openingIntent).id), nil
	}

	intentID, err := c.db.GetDmOpeningIntentID(ctx, chatID)
	if err != nil {
		return nil, err
	}
	c.openingCache.Set(key, openingIntent{id: copyIntentID(intentID)})
	return copyIntentID(intentID), nil
}

// openingIntent is a DM's held opening intent, id nil when the DM has none,
// so that none is held as an answer rather than read as a miss.
type openingIntent struct {
	id *commonpb.IntentId
}

// copyIntentID deep-copies an intent ID, nil for nil.
func copyIntentID(intentID *commonpb.IntentId) *commonpb.IntentId {
	if intentID == nil {
		return nil
	}
	return &commonpb.IntentId{Value: append([]byte(nil), intentID.Value...)}
}

func (c *Cache) GetDmFeedPage(ctx context.Context, userID *commonpb.UserId, chatType chatpb.ChatType, folder chat.Folder, snapshot time.Time, cursor *chat.DmFeedCursor, limit int) ([]*chat.Chat, error) {
	return c.db.GetDmFeedPage(ctx, userID, chatType, folder, snapshot, cursor, limit)
}

// GetMembers is cached for a DM: its member pair is fixed at creation, so a
// list once read is never stale. It is the read behind every DM broadcast (a
// message, a pointer advance, a reaction, typing), which otherwise costs a
// store read per event just to find the peer. A group's roster is mutable, so
// a group's list always defers to the backing store, as IsMember does. Errors
// — including ErrChatNotFound, since the DM may be created later — are not
// cached. The caller gets its own copy, so the cached list is never mutated
// through a result.
func (c *Cache) GetMembers(ctx context.Context, chatID *commonpb.ChatId) ([]*commonpb.UserId, error) {
	if chat.IsGroupChatID(chatID) {
		return c.db.GetMembers(ctx, chatID)
	}

	key := string(chatID.Value)
	if cached, ok := c.dmMembersCache.Get(key); ok {
		return copyUserIDs(cached.([]*commonpb.UserId)), nil
	}

	members, err := c.db.GetMembers(ctx, chatID)
	if err != nil {
		return nil, err
	}
	c.dmMembersCache.Set(key, copyUserIDs(members))
	// The list confirms each member's membership, so the membership cache can
	// be answered from it too.
	for _, member := range members {
		c.memberCache.Set(memberCacheKey(chatID, member), true)
	}
	return copyUserIDs(members), nil
}

// GetGroupMembersPage passes through: a group's roster is mutable and never
// cached here, as for GetMembers.
func (c *Cache) GetGroupMembersPage(ctx context.Context, chatID *commonpb.ChatId, after *commonpb.UserId, limit int) (chat.MembersPage, error) {
	return c.db.GetGroupMembersPage(ctx, chatID, after, limit)
}

// GetGroupRoster, GetGroupRosterPage and GetGroupMemberRecords pass through
// likewise: each is a read of the mutable membership records.
func (c *Cache) GetGroupRoster(ctx context.Context, chatID *commonpb.ChatId) (chat.RosterSummary, []chat.GroupMember, error) {
	return c.db.GetGroupRoster(ctx, chatID)
}

func (c *Cache) GetGroupRosterPage(ctx context.Context, chatID *commonpb.ChatId, after *chat.RosterPosition, limit int) ([]chat.GroupMember, error) {
	return c.db.GetGroupRosterPage(ctx, chatID, after, limit)
}

func (c *Cache) GetGroupMemberRecords(ctx context.Context, userID *commonpb.UserId, chatIDs []*commonpb.ChatId) (map[string]chat.GroupMember, error) {
	return c.db.GetGroupMemberRecords(ctx, userID, chatIDs)
}

func (c *Cache) GetGroupRosterSummary(ctx context.Context, chatID *commonpb.ChatId) (chat.RosterSummary, error) {
	return c.db.GetGroupRosterSummary(ctx, chatID)
}

func (c *Cache) GetGroupRosterSummaries(ctx context.Context, chatIDs []*commonpb.ChatId) (map[string]chat.RosterSummary, error) {
	return c.db.GetGroupRosterSummaries(ctx, chatIDs)
}

// GetGroupRules is cached for a private group, until it goes unread for
// idleTTL, and never for a public one. A private group's read is its creator and its privacy, with no
// rules (see chat.RuleSet), all fixed at creation, so a cached entry is never
// stale. A public group's minimum balances may be changed by an edit (see
// chat.GroupEdit) made by any process, which this cache could never observe,
// so its read always reaches the store: every edit is evaluated everywhere
// from the next read, and Access's admission windows are the only staleness
// left (see chat.Access). A cached entry is shared by every caller and must
// be treated as read-only. Errors — including ErrChatNotFound, since the
// group may be created later — are not cached.
func (c *Cache) GetGroupRules(ctx context.Context, chatID *commonpb.ChatId) (chat.ChatRules, error) {
	key := string(chatID.Value)
	if cached, ok := c.rulesCache.Get(key); ok {
		return cached.(chat.ChatRules), nil
	}

	rules, err := c.db.GetGroupRules(ctx, chatID)
	if err != nil {
		return chat.ChatRules{}, err
	}
	if rules.IsPrivate {
		c.rulesCache.Set(key, rules)
	}
	return rules, nil
}

func (c *Cache) IsMember(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	// Group membership is mutable, so it is never cached here: a stale
	// positive would let a removed member keep reading and sending, and every
	// gate on a write or a send reads through this. Only chat.Access's Reads
	// view remembers a positive, briefly and for reads alone (see
	// chat.Access).
	if chat.IsGroupChatID(chatID) {
		return c.db.IsMember(ctx, chatID, userID)
	}

	key := memberCacheKey(chatID, userID)
	if cached, ok := c.memberCache.Get(key); ok {
		return cached.(bool), nil
	}

	isMember, err := c.db.IsMember(ctx, chatID, userID)
	if err == nil && isMember {
		// Only cache positive results: DM membership is fixed at creation, so a
		// confirmed member stays a member. A negative result is not cached —
		// the chat may not exist yet at check time and could later be created
		// with this user as a member.
		c.memberCache.Set(key, true)
	}
	return isMember, err
}

// Never cached, for the same reason group IsMember checks are not: group
// membership is mutable from other processes.
func (c *Cache) GetGroupMembershipsForUser(ctx context.Context, userID *commonpb.UserId, folder chat.Folder) ([]chat.GroupMembership, error) {
	return c.db.GetGroupMembershipsForUser(ctx, userID, folder)
}

func (c *Cache) GetGroupChatsForUser(ctx context.Context, userID *commonpb.UserId, folder chat.Folder) ([]*chat.Chat, error) {
	return c.db.GetGroupChatsForUser(ctx, userID, folder)
}

func (c *Cache) GetGroupChatsForUserByIDs(ctx context.Context, userID *commonpb.UserId, folder chat.Folder, chatIDs []*commonpb.ChatId) ([]*chat.Chat, error) {
	return c.db.GetGroupChatsForUserByIDs(ctx, userID, folder, chatIDs)
}

// GetGroupChatsByID passes through: a group's record changes with every edit
// and send, and only what is fixed at creation is held here.
func (c *Cache) GetGroupChatsByID(ctx context.Context, chatIDs []*commonpb.ChatId) (map[string]*chat.Chat, error) {
	return c.db.GetGroupChatsByID(ctx, chatIDs)
}

func (c *Cache) AdvanceLastMessage(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId, ts time.Time) (bool, []*commonpb.UserId, error) {
	return c.db.AdvanceLastMessage(ctx, chatID, messageID, ts)
}

func (c *Cache) SetMute(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, mute chat.Mute) (chat.ViewerState, bool, error) {
	return c.db.SetMute(ctx, chatID, userID, mute)
}

func (c *Cache) ClearMute(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (chat.ViewerState, bool, error) {
	return c.db.ClearMute(ctx, chatID, userID)
}

// SetArchived and GetArchivedChats pass through: viewer state is never
// cached, and an archive is part of it.
func (c *Cache) SetArchived(ctx context.Context, ch *chat.Chat, userID *commonpb.UserId, archived bool, now time.Time) (chat.ViewerState, bool, error) {
	return c.db.SetArchived(ctx, ch, userID, archived, now)
}

func (c *Cache) GetArchivedChats(ctx context.Context, userID *commonpb.UserId) ([]chat.ArchivedChat, error) {
	return c.db.GetArchivedChats(ctx, userID)
}

func (c *Cache) GetViewerStates(ctx context.Context, userID *commonpb.UserId, chatIDs []*commonpb.ChatId) (map[string]chat.ViewerState, error) {
	return c.db.GetViewerStates(ctx, userID, chatIDs)
}

func (c *Cache) GetViewerStatesForUsers(ctx context.Context, chatID *commonpb.ChatId, userIDs []*commonpb.UserId) (map[string]chat.ViewerState, error) {
	return c.db.GetViewerStatesForUsers(ctx, chatID, userIDs)
}

func (c *Cache) SetSilence(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, silence chat.Silence, now time.Time) (chat.ViewerState, bool, error) {
	return c.db.SetSilence(ctx, chatID, userID, silence, now)
}

func (c *Cache) ClearSilence(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (chat.ViewerState, bool, error) {
	return c.db.ClearSilence(ctx, chatID, userID)
}

func (c *Cache) BanUser(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, now time.Time, discardKeyEnvelope bool) (chat.BanResult, error) {
	return c.db.BanUser(ctx, chatID, userID, now, discardKeyEnvelope)
}

func (c *Cache) UnbanUser(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (chat.ViewerState, bool, error) {
	return c.db.UnbanUser(ctx, chatID, userID)
}

func (c *Cache) GetRestrictedUsersPage(ctx context.Context, chatID *commonpb.ChatId, after *chat.RestrictionPosition, limit int) ([]chat.RestrictedUser, error) {
	return c.db.GetRestrictedUsersPage(ctx, chatID, after, limit)
}

func (c *Cache) GetMutedUsers(ctx context.Context, chatID *commonpb.ChatId, now time.Time, limit int) ([]*commonpb.UserId, error) {
	return c.db.GetMutedUsers(ctx, chatID, now, limit)
}

func (c *Cache) GetMutedUsersPage(ctx context.Context, chatID *commonpb.ChatId, now time.Time, lo, hi *commonpb.UserId) ([]*commonpb.UserId, error) {
	return c.db.GetMutedUsersPage(ctx, chatID, now, lo, hi)
}

func (c *Cache) GetMutedCount(ctx context.Context, chatID *commonpb.ChatId) (uint64, error) {
	return c.db.GetMutedCount(ctx, chatID)
}

// RecordSend answers a throttled send itself, with no store request: the
// backing store reads the record to find a send throttled (see
// chat.Store.RecordSend), so leaving the throttle to it would cost a read per
// message. Each send this
// process saw recorded is held for ActivityRecordInterval, keyed by (group,
// user), and a send the interval has not yet cleared since it is answered
// false, exactly as the store would answer it: the record only moves forward,
// so it holds at least what was seen recorded here, whatever other processes
// have written since. A send this process has not seen within the interval,
// or one the store refused, goes to the store, so a stale entry can cost a
// store request but never skip a record. Each process throttles on its own,
// so a user's sends spread across several processes cost up to one store
// request per process per interval, of which the store records one. A send the store would reject outright (a DM ID, a time before the
// epoch) is never answered here.
func (c *Cache) RecordSend(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, sentAt time.Time) (bool, error) {
	sentAtMillis := sentAt.UnixMilli()
	if !chat.IsGroupChatID(chatID) || sentAtMillis <= 0 {
		return c.db.RecordSend(ctx, chatID, userID, sentAt)
	}

	key := sendActivityCacheKey(chatID, userID)
	cached, ok := c.sendActivityCache.Get(key)
	if ok && cached.(int64) > sentAtMillis-chat.ActivityRecordInterval.Milliseconds() {
		return false, nil
	}

	recorded, err := c.db.RecordSend(ctx, chatID, userID, sentAt)
	if err != nil || !recorded {
		return recorded, err
	}
	// A concurrent record may have held a later send; keep whichever bound is
	// higher. The read and write race, but either value is a true bound.
	if cached, ok := c.sendActivityCache.Get(key); !ok || cached.(int64) < sentAtMillis {
		c.sendActivityCache.SetWithTTL(key, sentAtMillis, chat.ActivityRecordInterval)
	}
	return true, nil
}

func (c *Cache) GetRecentSenders(ctx context.Context, chatID *commonpb.ChatId, limit int) ([]chat.RecentSender, error) {
	return c.db.GetRecentSenders(ctx, chatID, limit)
}

func (c *Cache) GetActiveSenders(ctx context.Context, chatID *commonpb.ChatId, limit int) ([]chat.RecentSender, error) {
	return c.db.GetActiveSenders(ctx, chatID, limit)
}

func (c *Cache) GetLastSentAt(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (time.Time, bool, error) {
	return c.db.GetLastSentAt(ctx, chatID, userID)
}

// The key envelope methods pass through: an envelope is read once per chat
// per install, and one a user wrapped for themself replaces the one they were
// admitted with, so there is nothing worth holding and something to get wrong.
func (c *Cache) SetKeyEnvelope(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, envelope chat.KeyEnvelope) (chat.KeyEnvelope, error) {
	return c.db.SetKeyEnvelope(ctx, chatID, userID, envelope)
}

func (c *Cache) GetKeyEnvelope(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (chat.KeyEnvelope, error) {
	return c.db.GetKeyEnvelope(ctx, chatID, userID)
}

// The lobby methods pass through: a lobby moves with every entry and
// admission, from any process, and every read of one is already a single
// query.
func (c *Cache) EnterLobby(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, limits chat.LobbyLimits) (chat.LobbyEntry, bool, error) {
	return c.db.EnterLobby(ctx, chatID, userID, limits)
}

func (c *Cache) LeaveLobby(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId) (bool, error) {
	return c.db.LeaveLobby(ctx, chatID, userID)
}

func (c *Cache) GetLobbyEntries(ctx context.Context, userID *commonpb.UserId, chatIDs []*commonpb.ChatId) (map[string]chat.LobbyEntry, error) {
	return c.db.GetLobbyEntries(ctx, userID, chatIDs)
}

func (c *Cache) GetLobbyPage(ctx context.Context, chatID *commonpb.ChatId, after *chat.LobbyPosition, limit int) ([]chat.LobbyEntry, error) {
	return c.db.GetLobbyPage(ctx, chatID, after, limit)
}

func (c *Cache) AdmitFromLobby(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, envelope chat.KeyEnvelope) (bool, chat.RosterSummary, error) {
	return c.db.AdmitFromLobby(ctx, chatID, userID, envelope)
}

// The featured groups methods pass through: a list is read once per profile
// view, is one query, and changes from any process.
func (c *Cache) SetFeaturedGroups(ctx context.Context, userID *commonpb.UserId, chatIDs []*commonpb.ChatId) (chat.FeaturedGroups, bool, error) {
	return c.db.SetFeaturedGroups(ctx, userID, chatIDs)
}

func (c *Cache) GetFeaturedGroups(ctx context.Context, userID *commonpb.UserId) (chat.FeaturedGroups, error) {
	return c.db.GetFeaturedGroups(ctx, userID)
}

// The pin methods pass through: any member a chat permits may pin or unpin,
// from any process, and the reads are what the caller is told of the pins it
// just changed, so nothing of a chat's pins is held.

func (c *Cache) PinMessage(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId, pinnedBy *commonpb.UserId, pinnedAt time.Time, maxPins int) (chat.PinSummary, bool, error) {
	return c.db.PinMessage(ctx, chatID, messageID, pinnedBy, pinnedAt, maxPins)
}

func (c *Cache) UnpinMessage(ctx context.Context, chatID *commonpb.ChatId, messageID *messagingpb.MessageId) (chat.PinSummary, bool, error) {
	return c.db.UnpinMessage(ctx, chatID, messageID)
}

func (c *Cache) GetPinSummaries(ctx context.Context, chatIDs []*commonpb.ChatId) (map[string]chat.PinSummary, error) {
	return c.db.GetPinSummaries(ctx, chatIDs)
}

func (c *Cache) GetPinsPage(ctx context.Context, chatID *commonpb.ChatId, after *chat.PinPosition, limit int) ([]chat.Pin, error) {
	return c.db.GetPinsPage(ctx, chatID, after, limit)
}

// The invite methods pass through: an invite's use count and revoke change
// with every join and revoke, from any process, and its record is read once
// per create, preview, join or listing, so there is nothing worth holding.
func (c *Cache) CreateInvite(ctx context.Context, invite chat.Invite, keyCopy *chatpb.InviteKeyEnvelope, maxActive int, now time.Time) (chat.Invite, bool, error) {
	return c.db.CreateInvite(ctx, invite, keyCopy, maxActive, now)
}

func (c *Cache) GetInvite(ctx context.Context, inviteID *chatpb.InviteId) (chat.Invite, error) {
	return c.db.GetInvite(ctx, inviteID)
}

func (c *Cache) GetChatInvitesPage(ctx context.Context, chatID *commonpb.ChatId, createdBy *commonpb.UserId, after *chat.InvitePosition, limit int) ([]chat.Invite, error) {
	return c.db.GetChatInvitesPage(ctx, chatID, createdBy, after, limit)
}

func (c *Cache) RevokeInvite(ctx context.Context, chatID *commonpb.ChatId, inviteID *chatpb.InviteId, now time.Time) (chat.Invite, bool, error) {
	return c.db.RevokeInvite(ctx, chatID, inviteID, now)
}

// JoinWithInvite passes through, like every membership write: group
// membership is never cached.
func (c *Cache) JoinWithInvite(ctx context.Context, chatID *commonpb.ChatId, userID *commonpb.UserId, inviteID *chatpb.InviteId, secretEnvelope *chatpb.InviteSecretEnvelope, now time.Time) (chat.JoinWithInviteResult, error) {
	return c.db.JoinWithInvite(ctx, chatID, userID, inviteID, secretEnvelope, now)
}

// The holdings methods pass through: a snapshot is replaced by a refresh in
// any process, and its readers are batched already.
func (c *Cache) PutGroupHoldings(ctx context.Context, h chat.GroupHoldings) (bool, error) {
	return c.db.PutGroupHoldings(ctx, h)
}

func (c *Cache) GetGroupHoldings(ctx context.Context, chatIDs []*commonpb.ChatId) (map[string]chat.GroupHoldings, error) {
	return c.db.GetGroupHoldings(ctx, chatIDs)
}

func (c *Cache) GetTopGroupsByHoldings(ctx context.Context, mint *commonpb.PublicKey, limit int) ([]chat.GroupHoldings, error) {
	return c.db.GetTopGroupsByHoldings(ctx, mint, limit)
}

func (c *Cache) EnqueueHoldingsRefresh(ctx context.Context, chatID *commonpb.ChatId, mint *commonpb.PublicKey, dueAt time.Time) (bool, error) {
	return c.db.EnqueueHoldingsRefresh(ctx, chatID, mint, dueAt)
}

func (c *Cache) GetDueHoldingsRefreshes(ctx context.Context, asOf time.Time, limit int) ([]chat.HoldingsRefresh, error) {
	return c.db.GetDueHoldingsRefreshes(ctx, asOf, limit)
}

func (c *Cache) ClaimHoldingsRefresh(ctx context.Context, chatID *commonpb.ChatId, asOf, until time.Time) (bool, error) {
	return c.db.ClaimHoldingsRefresh(ctx, chatID, asOf, until)
}

func (c *Cache) RescheduleHoldingsRefresh(ctx context.Context, chatID *commonpb.ChatId, dueAt time.Time, attempts uint32) error {
	return c.db.RescheduleHoldingsRefresh(ctx, chatID, dueAt, attempts)
}

// sendActivityCacheKey keys the activity cache by (group, user). Only group
// IDs are held, and they are fixed width (chat.GroupChatIDSize), so
// concatenating the raw bytes is unambiguous.
func sendActivityCacheKey(chatID *commonpb.ChatId, userID *commonpb.UserId) string {
	return string(chatID.Value) + string(userID.Value)
}

// memberCacheKey keys the membership cache by (chat, user). Only DM memberships
// are cached, and DM chat IDs are fixed width (chat.DmChatIDSize), so
// concatenating the raw bytes is unambiguous.
func memberCacheKey(chatID *commonpb.ChatId, userID *commonpb.UserId) string {
	return string(chatID.Value) + string(userID.Value)
}

// copyUserIDs deep-copies a member list, so a cached list and the lists handed
// to callers share no memory.
func copyUserIDs(userIDs []*commonpb.UserId) []*commonpb.UserId {
	out := make([]*commonpb.UserId, len(userIDs))
	for i, id := range userIDs {
		out[i] = &commonpb.UserId{Value: append([]byte(nil), id.Value...)}
	}
	return out
}
