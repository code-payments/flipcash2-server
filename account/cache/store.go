package cache

import (
	"bytes"
	"context"
	"time"

	"github.com/ReneKroon/ttlcache"
	"github.com/mr-tron/base58"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	"github.com/code-payments/flipcash2-server/account"
)

// Cache wraps an account.Store, caching key bindings, positive registration
// and the staff flag. Each entry is dropped once it has gone unread for
// idleTTL, so the cache is bounded by the users active in that window rather
// than by every user the process has seen; a dropped entry costs its next
// read one store request, and is held again from it. A read extends an
// entry's life, so an entry read at least once per idleTTL is held as long as
// it would be without one.
type Cache struct {
	db                  account.Store
	pubkeyToUserCache   *ttlcache.Cache
	userToPubkeysCache  *ttlcache.Cache
	registeredUserCache *ttlcache.Cache
	staffFlagCache      *ttlcache.Cache
}

// idleTTL is how long an entry is held after its last read (see Cache).
const idleTTL = time.Hour

func NewInCache(db account.Store) account.Store {
	return &Cache{
		db:                  db,
		pubkeyToUserCache:   newIdleCache(),
		userToPubkeysCache:  newIdleCache(),
		registeredUserCache: newIdleCache(),
		staffFlagCache:      newIdleCache(),
	}
}

// newIdleCache returns a cache whose entries are dropped once unread for
// idleTTL (see Cache).
func newIdleCache() *ttlcache.Cache {
	c := ttlcache.NewCache()
	c.SetTTL(idleTTL)
	return c
}

func (c *Cache) Bind(ctx context.Context, userID *commonpb.UserId, pubKey *commonpb.PublicKey) (*commonpb.UserId, error) {
	return c.db.Bind(ctx, userID, pubKey)
}

func (c *Cache) GetUserId(ctx context.Context, pubKey *commonpb.PublicKey) (*commonpb.UserId, error) {
	cached, ok := c.pubkeyToUserCache.Get(string(pubKey.Value))
	if !ok {
		userID, err := c.db.GetUserId(ctx, pubKey)
		if err == nil {
			cloned := proto.Clone(userID).(*commonpb.UserId)
			c.pubkeyToUserCache.Set(string(pubKey.Value), cloned)
		}
		return userID, err
	}
	cloned := proto.Clone(cached.(*commonpb.UserId)).(*commonpb.UserId)
	return cloned, nil
}

// GetUserIds answers what it can from the cache GetUserId fills and reads the
// rest from the DB in one batch, caching positive results only: a key's binding
// never changes once made (one key per user, never unbound), but a key with
// none may be bound later. Like the DB's, the result is keyed by base58 public
// key, while the cache is keyed by the key's bytes.
func (c *Cache) GetUserIds(ctx context.Context, pubKeys []*commonpb.PublicKey) (map[string]*commonpb.UserId, error) {
	res := make(map[string]*commonpb.UserId, len(pubKeys))
	var misses []*commonpb.PublicKey
	for _, pubKey := range pubKeys {
		if cached, ok := c.pubkeyToUserCache.Get(string(pubKey.Value)); ok {
			res[base58.Encode(pubKey.Value)] = proto.Clone(cached.(*commonpb.UserId)).(*commonpb.UserId)
			continue
		}
		misses = append(misses, pubKey)
	}
	if len(misses) == 0 {
		return res, nil
	}

	fetched, err := c.db.GetUserIds(ctx, misses)
	if err != nil {
		return nil, err
	}
	for _, pubKey := range misses {
		userID, ok := fetched[base58.Encode(pubKey.Value)]
		if !ok {
			continue
		}
		c.pubkeyToUserCache.Set(string(pubKey.Value), proto.Clone(userID).(*commonpb.UserId))
		res[base58.Encode(pubKey.Value)] = userID
	}
	return res, nil
}

// GetPubKeys caches positive results only: a user's bound key never changes
// once bound (one per user, never unbound), but a user with none may bind one.
func (c *Cache) GetPubKeys(ctx context.Context, userID *commonpb.UserId) ([]*commonpb.PublicKey, error) {
	if cached, ok := c.userToPubkeysCache.Get(string(userID.Value)); ok {
		return clonePubKeys(cached.([]*commonpb.PublicKey)), nil
	}
	pubKeys, err := c.db.GetPubKeys(ctx, userID)
	if err == nil && len(pubKeys) > 0 {
		c.userToPubkeysCache.Set(string(userID.Value), clonePubKeys(pubKeys))
	}
	return pubKeys, err
}

// GetPubKeysForUsers answers what it can from the cache and reads the rest
// from the DB in one batch, caching positive results only (see GetPubKeys).
func (c *Cache) GetPubKeysForUsers(ctx context.Context, userIDs []*commonpb.UserId) (map[string][]*commonpb.PublicKey, error) {
	res := make(map[string][]*commonpb.PublicKey, len(userIDs))
	var misses []*commonpb.UserId
	for _, userID := range userIDs {
		if cached, ok := c.userToPubkeysCache.Get(string(userID.Value)); ok {
			res[string(userID.Value)] = clonePubKeys(cached.([]*commonpb.PublicKey))
			continue
		}
		misses = append(misses, userID)
	}
	if len(misses) == 0 {
		return res, nil
	}

	fetched, err := c.db.GetPubKeysForUsers(ctx, misses)
	if err != nil {
		return nil, err
	}
	for userKey, pubKeys := range fetched {
		if len(pubKeys) > 0 {
			c.userToPubkeysCache.Set(userKey, clonePubKeys(pubKeys))
		}
		res[userKey] = pubKeys
	}
	return res, nil
}

func clonePubKeys(pubKeys []*commonpb.PublicKey) []*commonpb.PublicKey {
	cloned := make([]*commonpb.PublicKey, len(pubKeys))
	for i, pubKey := range pubKeys {
		cloned[i] = proto.Clone(pubKey).(*commonpb.PublicKey)
	}
	return cloned
}

func (c *Cache) IsAuthorized(ctx context.Context, userID *commonpb.UserId, pubKey *commonpb.PublicKey) (bool, error) {
	linkedUserID, err := c.GetUserId(ctx, pubKey)
	if err != nil {
		return false, err
	}
	return bytes.Equal(linkedUserID.Value, userID.Value), nil
}

func (c *Cache) IsStaff(ctx context.Context, userID *commonpb.UserId) (bool, error) {
	cached, ok := c.staffFlagCache.Get(string(userID.Value))
	if !ok {
		isStaff, err := c.db.IsStaff(ctx, userID)
		if err == nil {
			c.staffFlagCache.Set(string(userID.Value), isStaff)
		}
		return isStaff, err
	}
	return cached.(bool), nil
}

func (c *Cache) IsRegistered(ctx context.Context, userID *commonpb.UserId) (bool, error) {
	cached, ok := c.registeredUserCache.Get(string(userID.Value))
	if !ok {
		isRegistered, err := c.db.IsRegistered(ctx, userID)
		if err == nil && isRegistered {
			// Only cache positive results
			c.registeredUserCache.Set(string(userID.Value), isRegistered)
		}
		return isRegistered, err
	}
	return cached.(bool), nil
}

func (c *Cache) SetRegistrationFlag(ctx context.Context, userID *commonpb.UserId, isRegistered bool) error {
	return c.db.SetRegistrationFlag(ctx, userID, isRegistered)
}
