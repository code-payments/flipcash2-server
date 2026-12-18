package dynamodb

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/offramp/coinbase"
)

// The payout store is one table, keyed on pk and sk (S). Times are Unix nanos
// (N), amounts whole cents (N), and IDs of Flipcash's raw bytes (B) unless
// said otherwise. An optional value is an absent attribute when it is not set.
//
//	pk = "user#<user ID hex>", every record of a user in one partition, with sk
//	one of:
//
//	  #user                the coinbase.User: coinbase_account_id (S),
//	                       deposit_address and deposit_address_id (S) and
//	                       deposit_address_active (BOOL), all three or none,
//	                       ach_version_id (S), ach_agreed_at,
//	                       ach_ip_address and ach_user_agent (S, as given),
//	                       all four or none, and version.
//	  account#<id hex>     a coinbase.BankAccount: bank_link_id, state (S),
//	                       payment_method_id, plaid_item_id and
//	                       plaid_account_id, both or neither, refused_by and
//	                       refusal (S), ach_version_id (S) and ach_agreed_at
//	                       (never an IP address or user agent),
//	                       enable_attempt (N), enabling_until, created_at,
//	                       updated_at, version, nudges (N), and the index
//	                       attributes below.
//	  payout#<id hex>      a coinbase.Payout: swap_id, bank_account_id,
//	                       bank_link_id, account_name, account_mask,
//	                       account_type, institution_id, institution_name
//	                       and deposit_address (S), account_linked_at,
//	                       amount_cents, requester_ip_address (S, as given),
//	                       status and step (S), the transfer IDs
//	                       deposit_transfer_id, withdrawal_transfer_id,
//	                       return_transfer_id and wallet_transfer_id (S),
//	                       withdrawal_attempt and wallet_attempt (N),
//	                       bank_amount_cents,
//	                       returned_amount_cents, return_reason (S),
//	                       started_at, updated_at, version, nudges (N), and the
//	                       index attributes below. A payout ID is a UUID of
//	                       version 7, so the sort keys of payouts are in the
//	                       order they were started.
//
//	pk = "swap#<swap ID hex>", sk = "#swap"
//	                       the payout the swap is the source of: user_id and
//	                       payout_id. That this item exists at most once is
//	                       what makes a swap the source of one payout only.
//	pk = "cbaccount#<Coinbase account ID>", sk = "#account"
//	                       the user whose Coinbase account it is: user_id.
//	pk = "transfer#<Coinbase transfer ID>", sk = "#transfer"
//	                       the payout that recorded the transfer, as its
//	                       deposit, withdrawal, return or wallet transfer:
//	                       user_id and payout_id. That this item exists at
//	                       most once is what makes a transfer one payout's.
//	pk = "#sweep", sk = "#transfers"
//	                       the coinbase.Sweep: last_started_at, held_until, and
//	                       version.
//
// by_due_at, a sparse GSI, is the due queue: hashed on due_queue, "payout" or
// "account", and ranged on due_at. A bank account or payout has the two
// exactly while it is due (DueAt), and no other item ever has them. It projects
// the whole item, since what is listed is a whole record. Each of its two
// partitions takes a few writes per payout or bank account enabled, far below
// what a partition can.
//
// A write is decided in Go from a strongly consistent read, on the model's
// methods the memory store uses too (User.AgreeAch, BankAccount.TakeLease,
// Payout.Update and the rest), and conditioned on the item being as it was
// read: absent for a record at version 0, and otherwise at the version read,
// and for a bank account or payout with the nudges and due time read too, so
// that neither a nudge nor a claim, which move no version, is lost to it.
// What must agree is written in one TransactWriteItems: the user and the
// lookup of their Coinbase account; a new payout, its swap's lookup, and a
// check that its deposit address is the user's, and active; a payout and the
// lookups of
// the transfers an update gives it, at most four. A claim is one conditional
// UpdateItem, whose condition is the whole decision, and a nudge one
// UpdateItem conditioned on the nudges and due time it read.
//
// A write is lost when a condition fails, or when DynamoDB cancels it for
// overlapping another transaction (TransactionConflict), which the SDK does
// not retry. Either way it is decided again from a fresh read, after a short
// jittered, doubling wait, within a bounded number of tries. A caller's
// version that the fresh read finds stale is ErrStale, and not tried again.
//
// A transaction the SDK sends again after losing the response is recognised by
// DynamoDB from the ClientRequestToken the SDK sets. A single-item write sent
// again loses its race to itself, and is decided again from a read that finds
// the change made: a record the caller named the version of is then
// ErrStale, which each method says.
const (
	// dueIndex is the sparse GSI of the due queue.
	dueIndex = "by_due_at"
	// queuePayout and queueAccount are its two partitions.
	queuePayout  = "payout"
	queueAccount = "account"

	userPKPrefix    = "user#"
	userSK          = "#user"
	accountSKPrefix = "account#"
	// accountsEnd sorts after every account's sort key, and before every
	// payout's.
	accountsEnd    = "account$"
	payoutSKPrefix = "payout#"

	swapPKPrefix            = "swap#"
	swapSK                  = "#swap"
	coinbaseAccountPKPrefix = "cbaccount#"
	coinbaseAccountSK       = "#account"
	transferPKPrefix        = "transfer#"
	transferSK              = "#transfer"
	sweepPK                 = "#sweep"
	sweepSK                 = "#transfers"

	attrPK       = "pk"        // S
	attrSK       = "sk"        // S
	attrVersion  = "version"   // N, on every record but a lookup
	attrNudges   = "nudges"    // N, bank accounts and payouts
	attrDueQueue = "due_queue" // S, queuePayout or queueAccount (GSI hash)
	attrDueAt    = "due_at"    // N, nanos (GSI range)

	// Users
	attrCoinbaseAccountID = "coinbase_account_id"    // S
	attrDepositAddress    = "deposit_address"        // S, on a payout too
	attrDepositAddressID  = "deposit_address_id"     // S
	attrDepositActive     = "deposit_address_active" // BOOL
	attrAchVersionID      = "ach_version_id"         // S, on a bank account too
	attrAchAgreedAt       = "ach_agreed_at"          // N, on a bank account too
	attrAchIPAddress      = "ach_ip_address"         // S, on a user only
	attrAchUserAgent      = "ach_user_agent"         // S, on a user only

	// Bank accounts
	attrLinkID          = "bank_link_id"      // B, on a payout too
	attrState           = "state"             // S
	attrPaymentMethodID = "payment_method_id" // S
	attrItemID          = "plaid_item_id"     // S
	attrPlaidAccountID  = "plaid_account_id"  // S
	attrRefusedBy       = "refused_by"        // S
	attrRefusal         = "refusal"           // S
	attrEnableAttempt   = "enable_attempt"    // N
	attrEnablingUntil   = "enabling_until"    // N
	attrCreatedAt       = "created_at"        // N
	attrUpdatedAt       = "updated_at"        // N, on a payout too

	// Payouts
	attrSwapID               = "swap_id"                // B
	attrAccountID            = "bank_account_id"        // B
	attrAccountName          = "account_name"           // S, may be empty
	attrAccountMask          = "account_mask"           // S, may be empty
	attrAccountType          = "account_type"           // S
	attrAccountLinkedAt      = "account_linked_at"      // N
	attrInstitutionID        = "institution_id"         // S
	attrInstitutionName      = "institution_name"       // S
	attrAmount               = "amount_cents"           // N
	attrRequesterIPAddress   = "requester_ip_address"   // S
	attrStatus               = "status"                 // S
	attrStep                 = "step"                   // S, may be empty
	attrDepositTransferID    = "deposit_transfer_id"    // S
	attrWithdrawalTransferID = "withdrawal_transfer_id" // S
	attrReturnTransferID     = "return_transfer_id"     // S
	attrWalletTransferID     = "wallet_transfer_id"     // S
	attrWithdrawalAttempt    = "withdrawal_attempt"     // N
	attrWalletAttempt        = "wallet_attempt"         // N
	attrBankAmount           = "bank_amount_cents"      // N
	attrReturnedAmount       = "returned_amount_cents"  // N
	attrReturnReason         = "return_reason"          // S
	attrStartedAt            = "started_at"             // N

	// Lookups
	attrUserID   = "user_id"   // B
	attrPayoutID = "payout_id" // B

	// Sweep
	attrLastStartedAt = "last_started_at" // N
	attrHeldUntil     = "held_until"      // N

	// maxWriteAttempts bounds how many times one change is tried against
	// concurrent writers before it fails, and writeBackoffBase and
	// writeBackoffMax shape the wait between tries.
	maxWriteAttempts = 32
	writeBackoffBase = 2 * time.Millisecond
	writeBackoffMax  = 100 * time.Millisecond

	codeConditionalCheckFailed = "ConditionalCheckFailed"
	codeTransactionConflict    = "TransactionConflict"
)

// errLostRace is a write lost to a concurrent one, or a read that met one, to
// be decided again from a fresh read (see untilDecided).
var errLostRace = errors.New("offramp records changed by another write")

type store struct {
	client *dynamodb.Client
	table  string
}

// NewInDynamoDB returns a coinbase.Store backed by the given DynamoDB table.
// Use CreateTables to provision it.
func NewInDynamoDB(client *dynamodb.Client, table string) coinbase.Store {
	return &store{client: client, table: table}
}

func (s *store) GetUser(ctx context.Context, userID *commonpb.UserId) (*coinbase.User, error) {
	item, err := s.get(ctx, userKey(userID))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, coinbase.ErrUserNotFound
	}
	return userFromItem(item)
}

func (s *store) GetUserByCoinbaseAccount(ctx context.Context, accountID string) (*coinbase.User, error) {
	item, err := s.get(ctx, coinbaseAccountKey(accountID))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, coinbase.ErrUserNotFound
	}
	d := &decoder{item: item}
	owner := &commonpb.UserId{Value: d.bytes(attrUserID)}
	if d.err != nil {
		return nil, fmt.Errorf("stored coinbase account lookup: %w", d.err)
	}
	return s.GetUser(ctx, owner)
}

func (s *store) GetUserAndBankAccounts(ctx context.Context, userID *commonpb.UserId) (*coinbase.User, []*coinbase.BankAccount, error) {
	pages := dynamodb.NewQueryPaginator(s.client, &dynamodb.QueryInput{
		TableName:                aws.String(s.table),
		KeyConditionExpression:   aws.String("#pk = :pk AND #sk BETWEEN :user AND :accountsEnd"),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK, "#sk": attrSK},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":          avS(userPK(userID)),
			":user":        avS(userSK),
			":accountsEnd": avS(accountsEnd),
		},
		ConsistentRead: aws.Bool(true),
	})
	var (
		user     *coinbase.User
		accounts = []*coinbase.BankAccount{}
	)
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, nil, err
		}
		for _, item := range page.Items {
			sk, _ := item[attrSK].(*types.AttributeValueMemberS)
			switch {
			case sk != nil && sk.Value == userSK:
				if user, err = userFromItem(item); err != nil {
					return nil, nil, err
				}
			case sk != nil && strings.HasPrefix(sk.Value, accountSKPrefix):
				account, err := accountFromItem(item)
				if err != nil {
					return nil, nil, err
				}
				accounts = append(accounts, account)
			}
		}
	}
	// The sort keys are the accounts' IDs in hex, so they are read in the
	// order of their IDs.
	return user, accounts, nil
}

func (s *store) RecordAchAgreement(ctx context.Context, userID *commonpb.UserId, ach coinbase.AchAgreement) (*coinbase.User, error) {
	return s.changeUser(ctx, "record ach agreement", userID, func(u *coinbase.User) (*coinbase.User, bool, error) {
		return u.AgreeAch(ach)
	})
}

func (s *store) SetDepositAddress(ctx context.Context, userID *commonpb.UserId, address, addressID string, active bool) (*coinbase.User, error) {
	return s.changeUser(ctx, "set deposit address", userID, func(u *coinbase.User) (*coinbase.User, bool, error) {
		return u.SetDepositAddress(address, addressID, active)
	})
}

func (s *store) MarkDepositAddressActive(ctx context.Context, userID *commonpb.UserId, address, addressID string) (*coinbase.User, error) {
	return s.changeUser(ctx, "mark deposit address active", userID, func(u *coinbase.User) (*coinbase.User, bool, error) {
		return u.MarkDepositAddressActive(address, addressID)
	})
}

// changeUser runs change on the user as stored, or on a new one for a user
// with none, which returns the user changed and whether to write it, and
// writes it if so, over the version read. what names the write in an error.
func (s *store) changeUser(ctx context.Context, what string, userID *commonpb.UserId, change func(*coinbase.User) (*coinbase.User, bool, error)) (*coinbase.User, error) {
	if err := coinbase.ValidateUserID(userID); err != nil {
		return nil, err
	}
	return untilDecided(ctx, what, func() (*coinbase.User, error) {
		stored, err := s.readUser(ctx, userID)
		if err != nil {
			return nil, err
		}
		out, changed, err := change(stored)
		if err != nil || !changed {
			return out, err
		}
		if err := s.put(ctx, s.putOver(userItem(out), versionOf(stored.Version))); err != nil {
			return nil, err
		}
		return out, nil
	})
}

func (s *store) SetCoinbaseAccount(ctx context.Context, userID *commonpb.UserId, accountID string) (*coinbase.User, error) {
	if err := coinbase.ValidateUserID(userID); err != nil {
		return nil, err
	}
	return untilDecided(ctx, "set coinbase account", func() (*coinbase.User, error) {
		lookupKey := coinbaseAccountKey(accountID)
		items, err := s.snapshot(ctx, userKey(userID), lookupKey)
		if err != nil {
			return nil, err
		}
		stored := coinbase.NewUser(userID)
		if items[0] != nil {
			if stored, err = userFromItem(items[0]); err != nil {
				return nil, err
			}
		}
		out, changed, err := stored.SetCoinbaseAccount(accountID)
		if err != nil || !changed {
			return out, err
		}
		if items[1] != nil {
			d := &decoder{item: items[1]}
			owner := d.bytes(attrUserID)
			if d.err != nil {
				return nil, fmt.Errorf("stored coinbase account lookup: %w", d.err)
			}
			if !bytes.Equal(owner, userID.Value) {
				return nil, coinbase.ErrCoinbaseAccountInUse
			}
		}
		if err := s.transact(ctx,
			types.TransactWriteItem{Put: s.putOver(userItem(out), versionOf(stored.Version))},
			types.TransactWriteItem{Put: &types.Put{
				TableName: aws.String(s.table),
				Item: withKey(lookupKey, map[string]types.AttributeValue{
					attrUserID: avB(userID.Value),
				}),
				ConditionExpression:       aws.String("attribute_not_exists(#pk) OR #user = :user"),
				ExpressionAttributeNames:  map[string]string{"#pk": attrPK, "#user": attrUserID},
				ExpressionAttributeValues: map[string]types.AttributeValue{":user": avB(userID.Value)},
			}},
		); err != nil {
			return nil, err
		}
		return out, nil
	})
}

// readUser returns the user as stored, or a new one for a user with none.
func (s *store) readUser(ctx context.Context, userID *commonpb.UserId) (*coinbase.User, error) {
	item, err := s.get(ctx, userKey(userID))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return coinbase.NewUser(userID), nil
	}
	return userFromItem(item)
}

func (s *store) GetBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID) (*coinbase.BankAccount, error) {
	item, err := s.get(ctx, accountKey(userID, id))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, coinbase.ErrBankAccountNotFound
	}
	return accountFromItem(item)
}

func (s *store) TakeEnableLease(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, linkID bankplaid.LinkID, now, until time.Time) (*coinbase.BankAccount, error) {
	if err := coinbase.ValidateAccountKey(userID, id); err != nil {
		return nil, err
	}
	return untilDecided(ctx, "take bank account enabling lease", func() (*coinbase.BankAccount, error) {
		stored, err := s.GetBankAccount(ctx, userID, id)
		if errors.Is(err, coinbase.ErrBankAccountNotFound) {
			stored = coinbase.NewBankAccount(userID, id, linkID, now)
		} else if err != nil {
			return nil, err
		}
		out, err := stored.TakeLease(linkID, now, until)
		if err != nil {
			return nil, err
		}
		if err := s.put(ctx, s.putOver(accountItem(out), accountAsRead(stored))); err != nil {
			return nil, err
		}
		return out, nil
	})
}

func (s *store) FinishEnable(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64, outcome *coinbase.EnableOutcome, now time.Time) (*coinbase.BankAccount, error) {
	if err := outcome.Validate(); err != nil {
		return nil, err
	}
	return s.changeAccount(ctx, "finish bank account enable", userID, id, func(a *coinbase.BankAccount) (*coinbase.BankAccount, bool, error) {
		out, err := a.FinishEnable(version, outcome, now)
		return out, true, err
	})
}

func (s *store) ReleaseEnableLease(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64, now time.Time) (*coinbase.BankAccount, error) {
	return s.changeAccount(ctx, "release bank account enabling lease", userID, id, func(a *coinbase.BankAccount) (*coinbase.BankAccount, bool, error) {
		out, err := a.ReleaseLease(version, now)
		return out, true, err
	})
}

func (s *store) UpdateBankAccount(ctx context.Context, account *coinbase.BankAccount, now time.Time) (*coinbase.BankAccount, error) {
	if err := account.Validate(); err != nil {
		return nil, err
	}
	return s.changeAccount(ctx, "update bank account", account.UserID, account.ID, func(a *coinbase.BankAccount) (*coinbase.BankAccount, bool, error) {
		return a.Update(account, now)
	})
}

// changeAccount runs change on a bank account as stored, which returns the
// account changed and whether to write it, and writes it if so, over the
// account as read. what names the write in an error.
func (s *store) changeAccount(ctx context.Context, what string, userID *commonpb.UserId, id bankplaid.AccountID, change func(*coinbase.BankAccount) (*coinbase.BankAccount, bool, error)) (*coinbase.BankAccount, error) {
	return untilDecided(ctx, what, func() (*coinbase.BankAccount, error) {
		stored, err := s.GetBankAccount(ctx, userID, id)
		if err != nil {
			return nil, err
		}
		out, write, err := change(stored)
		if err != nil || !write {
			return out, err
		}
		if err := s.put(ctx, s.putOver(accountItem(out), accountAsRead(stored))); err != nil {
			return nil, err
		}
		return out, nil
	})
}

func (s *store) DeleteBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, version uint64) error {
	_, err := untilDecided(ctx, "delete bank account", func() (struct{}, error) {
		stored, err := s.GetBankAccount(ctx, userID, id)
		switch {
		case errors.Is(err, coinbase.ErrBankAccountNotFound):
			return struct{}{}, nil
		case err != nil:
			return struct{}{}, err
		case stored.Version != version:
			return struct{}{}, coinbase.ErrStale
		}
		key := accountKey(userID, id)
		_, err = s.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
			TableName:                 aws.String(s.table),
			Key:                       key,
			ConditionExpression:       aws.String("#version = :version"),
			ExpressionAttributeNames:  map[string]string{"#version": attrVersion},
			ExpressionAttributeValues: map[string]types.AttributeValue{":version": avUint(version)},
		})
		return struct{}{}, asLostRace(err)
	})
	return err
}

// CreatePayout writes before it reads, since a swap is almost always new.
func (s *store) CreatePayout(ctx context.Context, payout *coinbase.Payout) (*coinbase.Payout, bool, error) {
	created, err := payout.Created()
	if err != nil {
		return nil, false, err
	}
	key := payoutKey(created.UserID, created.ID)
	claimKey := swapKey(created.SwapID)
	ownerKey := userKey(created.UserID)

	type result struct {
		payout  *coinbase.Payout
		created bool
	}
	out, err := untilDecided(ctx, "create payout", func() (result, error) {
		lost := s.transact(ctx,
			types.TransactWriteItem{Put: s.putOver(payoutItem(created), versionOf(0))},
			types.TransactWriteItem{Put: &types.Put{
				TableName: aws.String(s.table),
				Item: withKey(claimKey, map[string]types.AttributeValue{
					attrUserID:   avB(created.UserID.Value),
					attrPayoutID: avB(created.ID[:]),
				}),
				ConditionExpression:      aws.String("attribute_not_exists(#pk)"),
				ExpressionAttributeNames: map[string]string{"#pk": attrPK},
			}},
			// The user's deposit address never changes once set, nor stops
			// being active, so it is checked here rather than read.
			types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
				TableName:                aws.String(s.table),
				Key:                      ownerKey,
				ConditionExpression:      aws.String("#address = :address AND #active = :active"),
				ExpressionAttributeNames: map[string]string{"#address": attrDepositAddress, "#active": attrDepositActive},
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":address": avS(created.DepositAddress),
					":active":  avBool(true),
				},
			}},
		)
		if lost == nil {
			return result{created, true}, nil
		}
		if !errors.Is(lost, errLostRace) {
			return result{}, lost
		}

		items, err := s.snapshot(ctx, claimKey, key, ownerKey)
		if err != nil {
			return result{}, err
		}
		switch {
		case items[0] != nil:
			owner, id, err := payoutLookupFromItem(items[0])
			if err != nil {
				return result{}, err
			}
			if !bytes.Equal(owner.Value, created.UserID.Value) {
				return result{}, coinbase.ErrSwapClaimed
			}
			existing, err := s.GetPayout(ctx, owner, id)
			if errors.Is(err, coinbase.ErrPayoutNotFound) {
				return result{}, fmt.Errorf("inconsistent offramp records: swap %s names payout %s, which does not exist", created.SwapID, id)
			}
			return result{existing, false}, err
		case items[1] != nil:
			// Not reached but by a payout ID drawn twice.
			return result{}, fmt.Errorf("payout %s exists already", created.ID)
		case items[2] == nil:
			return result{}, coinbase.ErrDepositAddressMismatch
		}
		owner, err := userFromItem(items[2])
		if err != nil {
			return result{}, err
		}
		if owner.DepositAddress != created.DepositAddress || !owner.DepositAddressActive {
			return result{}, coinbase.ErrDepositAddressMismatch
		}
		return result{}, lost
	})
	return out.payout, out.created, err
}

func (s *store) GetPayout(ctx context.Context, userID *commonpb.UserId, id coinbase.PayoutID) (*coinbase.Payout, error) {
	item, err := s.get(ctx, payoutKey(userID, id))
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, coinbase.ErrPayoutNotFound
	}
	return payoutFromItem(item)
}

func (s *store) GetPayoutBySwap(ctx context.Context, swapID coinbase.SwapID) (*coinbase.Payout, error) {
	return s.lookUpPayout(ctx, swapKey(swapID))
}

func (s *store) GetPayoutByTransfer(ctx context.Context, transferID string) (*coinbase.Payout, error) {
	return s.lookUpPayout(ctx, transferKey(transferID))
}

// lookUpPayout returns the payout a lookup names, or ErrPayoutNotFound when
// there is no lookup.
func (s *store) lookUpPayout(ctx context.Context, key map[string]types.AttributeValue) (*coinbase.Payout, error) {
	item, err := s.get(ctx, key)
	if err != nil {
		return nil, err
	}
	if item == nil {
		return nil, coinbase.ErrPayoutNotFound
	}
	owner, id, err := payoutLookupFromItem(item)
	if err != nil {
		return nil, err
	}
	return s.GetPayout(ctx, owner, id)
}

func (s *store) ListPayouts(ctx context.Context, userID *commonpb.UserId, cursor *coinbase.PayoutID, limit int) ([]*coinbase.Payout, error) {
	payouts := []*coinbase.Payout{}
	if limit <= 0 {
		return payouts, nil
	}
	input := &dynamodb.QueryInput{
		TableName:                aws.String(s.table),
		KeyConditionExpression:   aws.String("#pk = :pk AND begins_with(#sk, :payouts)"),
		ExpressionAttributeNames: map[string]string{"#pk": attrPK, "#sk": attrSK},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":pk":      avS(userPK(userID)),
			":payouts": avS(payoutSKPrefix),
		},
		// The sort keys are in the order payouts were started, so backwards
		// is the latest started first.
		ScanIndexForward: aws.Bool(false),
		ConsistentRead:   aws.Bool(true),
		Limit:            aws.Int32(int32(min(limit, math.MaxInt32))),
	}
	if cursor != nil {
		input.ExclusiveStartKey = payoutKey(userID, *cursor)
	}
	pages := dynamodb.NewQueryPaginator(s.client, input)
	for pages.HasMorePages() && len(payouts) < limit {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			payout, err := payoutFromItem(item)
			if err != nil {
				return nil, err
			}
			payouts = append(payouts, payout)
		}
	}
	return payouts[:min(len(payouts), limit)], nil
}

func (s *store) UpdatePayout(ctx context.Context, payout *coinbase.Payout, now time.Time) (*coinbase.Payout, error) {
	if err := payout.Validate(); err != nil {
		return nil, err
	}
	return untilDecided(ctx, "update payout", func() (*coinbase.Payout, error) {
		stored, err := s.GetPayout(ctx, payout.UserID, payout.ID)
		if err != nil {
			return nil, err
		}
		out, write, err := stored.Update(payout, now)
		if err != nil || !write {
			return out, err
		}
		writes := []types.TransactWriteItem{{Put: s.putOver(payoutItem(out), payoutAsRead(stored))}}

		// Each transfer the update gives the payout is recorded as its own,
		// unless another payout has it. The lookups are read first to tell
		// that apart from a race, which the write's conditions settle.
		for _, transferID := range out.NewTransferIDs(stored) {
			lookupKey := transferKey(transferID)
			item, err := s.get(ctx, lookupKey)
			if err != nil {
				return nil, err
			}
			if item != nil {
				owner, id, err := payoutLookupFromItem(item)
				if err != nil {
					return nil, err
				}
				if !bytes.Equal(owner.Value, out.UserID.Value) || id != out.ID {
					return nil, coinbase.ErrTransferInUse
				}
			}
			writes = append(writes, types.TransactWriteItem{Put: &types.Put{
				TableName: aws.String(s.table),
				Item: withKey(lookupKey, map[string]types.AttributeValue{
					attrUserID:   avB(out.UserID.Value),
					attrPayoutID: avB(out.ID[:]),
				}),
				ConditionExpression:      aws.String("attribute_not_exists(#pk) OR (#user = :user AND #payout = :payout)"),
				ExpressionAttributeNames: map[string]string{"#pk": attrPK, "#user": attrUserID, "#payout": attrPayoutID},
				ExpressionAttributeValues: map[string]types.AttributeValue{
					":user":   avB(out.UserID.Value),
					":payout": avB(out.ID[:]),
				},
			}})
		}
		if len(writes) == 1 {
			err = s.put(ctx, writes[0].Put)
		} else {
			err = s.transact(ctx, writes...)
		}
		if err != nil {
			return nil, err
		}
		return out, nil
	})
}

func (s *store) GetPayoutsDue(ctx context.Context, asOf time.Time, limit int) ([]*coinbase.Payout, error) {
	return listDue(ctx, s, queuePayout, asOf, limit, payoutFromItem)
}

func (s *store) GetBankAccountsDue(ctx context.Context, asOf time.Time, limit int) ([]*coinbase.BankAccount, error) {
	return listDue(ctx, s, queueAccount, asOf, limit, accountFromItem)
}

// listDue lists up to limit records of a queue due at asOf, longest due
// first, decoded with decode. One that cannot be decoded is left out, and
// named in the error returned with the others.
func listDue[T any](ctx context.Context, s *store, queue string, asOf time.Time, limit int, decode func(map[string]types.AttributeValue) (*T, error)) ([]*T, error) {
	var due []*T
	if limit <= 0 {
		return due, nil
	}
	pages := dynamodb.NewQueryPaginator(s.client, &dynamodb.QueryInput{
		TableName:                aws.String(s.table),
		IndexName:                aws.String(dueIndex),
		KeyConditionExpression:   aws.String("#queue = :queue AND #due <= :asOf"),
		ExpressionAttributeNames: map[string]string{"#queue": attrDueQueue, "#due": attrDueAt},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":queue": avS(queue),
			":asOf":  avTime(asOf),
		},
		// The range key is the due time, so the query is longest due first.
		Limit: aws.Int32(int32(min(limit, math.MaxInt32))),
	})
	var failed error
	for pages.HasMorePages() && len(due) < limit {
		page, err := pages.NextPage(ctx)
		if err != nil {
			failed = errors.Join(failed, err)
			break
		}
		for _, item := range page.Items {
			record, err := decode(item)
			if err != nil {
				failed = errors.Join(failed, err)
				continue
			}
			due = append(due, record)
		}
	}
	return due[:min(len(due), limit)], failed
}

func (s *store) ClaimPayout(ctx context.Context, userID *commonpb.UserId, id coinbase.PayoutID, asOf, until time.Time) (*coinbase.Payout, error) {
	if err := coinbase.ValidateClaim(asOf, until); err != nil {
		return nil, err
	}
	item, err := s.claim(ctx, "claim payout", payoutKey(userID, id), asOf, until)
	if err != nil {
		return nil, err
	}
	return payoutFromItem(item)
}

func (s *store) ClaimBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, asOf, until time.Time) (*coinbase.BankAccount, error) {
	if err := coinbase.ValidateClaim(asOf, until); err != nil {
		return nil, err
	}
	item, err := s.claim(ctx, "claim bank account", accountKey(userID, id), asOf, until)
	if err != nil {
		return nil, err
	}
	return accountFromItem(item)
}

// claim moves the due time of the item on to until when it is due at asOf,
// and returns it as it then stands, or ErrNotDue.
func (s *store) claim(ctx context.Context, what string, key map[string]types.AttributeValue, asOf, until time.Time) (map[string]types.AttributeValue, error) {
	return untilDecided(ctx, what, func() (map[string]types.AttributeValue, error) {
		out, err := s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                aws.String(s.table),
			Key:                      key,
			UpdateExpression:         aws.String("SET #due = :until"),
			ConditionExpression:      aws.String("#due <= :asOf"),
			ExpressionAttributeNames: map[string]string{"#due": attrDueAt},
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":asOf":  avTime(asOf),
				":until": avTime(until),
			},
			ReturnValues: types.ReturnValueAllNew,
		})
		// The condition is the whole decision, and fails too where there is no
		// due time or no item, so its failure is the answer and not a race.
		var failed *types.ConditionalCheckFailedException
		if errors.As(err, &failed) {
			return nil, coinbase.ErrNotDue
		} else if err != nil {
			return nil, asLostRace(err)
		}
		return out.Attributes, nil
	})
}

func (s *store) NudgePayout(ctx context.Context, userID *commonpb.UserId, id coinbase.PayoutID, at time.Time) error {
	return s.nudge(ctx, "nudge payout", payoutKey(userID, id), queuePayout, at, coinbase.ErrPayoutNotFound)
}

func (s *store) NudgeBankAccount(ctx context.Context, userID *commonpb.UserId, id bankplaid.AccountID, at time.Time) error {
	return s.nudge(ctx, "nudge bank account", accountKey(userID, id), queueAccount, at, coinbase.ErrBankAccountNotFound)
}

// nudge makes the item due at at unless it is due earlier already, in queue,
// and counts the nudge, over the nudges and due time read. It is notFound when
// there is no item.
func (s *store) nudge(ctx context.Context, what string, key map[string]types.AttributeValue, queue string, at time.Time, notFound error) error {
	_, err := untilDecided(ctx, what, func() (struct{}, error) {
		item, err := s.get(ctx, key)
		if err != nil {
			return struct{}{}, err
		}
		if item == nil {
			return struct{}{}, notFound
		}
		d := &decoder{item: item}
		read := readState{exists: true, scheduled: true, nudges: d.uint(attrNudges), dueAt: d.optionalTime(attrDueAt)}
		if d.err != nil {
			return struct{}{}, fmt.Errorf("stored %s: %w", queue, d.err)
		}
		condition := read.condition()
		condition.names["#queue"] = attrDueQueue
		condition.values[":queue"] = avS(queue)
		condition.values[":nudged"] = avTime(*coinbase.NudgedDue(read.dueAt, at))
		condition.values[":nudges"] = avUint(read.nudges + 1)
		_, err = s.client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName:                 aws.String(s.table),
			Key:                       key,
			UpdateExpression:          aws.String("SET #queue = :queue, #due = :nudged, #nudges = :nudges"),
			ConditionExpression:       condition.expression,
			ExpressionAttributeNames:  condition.names,
			ExpressionAttributeValues: condition.values,
		})
		return struct{}{}, asLostRace(err)
	})
	return err
}

func (s *store) GetSweep(ctx context.Context) (*coinbase.Sweep, error) {
	item, err := s.get(ctx, sweepKey())
	if err != nil {
		return nil, err
	}
	if item == nil {
		return &coinbase.Sweep{}, nil
	}
	return sweepFromItem(item)
}

func (s *store) TakeSweep(ctx context.Context, now, until time.Time) (*coinbase.Sweep, error) {
	return s.changeSweep(ctx, "take transfer sweep", func(sweep *coinbase.Sweep) (*coinbase.Sweep, error) {
		return sweep.Take(now, until)
	})
}

func (s *store) FinishSweep(ctx context.Context, version uint64, startedAt time.Time) (*coinbase.Sweep, error) {
	return s.changeSweep(ctx, "finish transfer sweep", func(sweep *coinbase.Sweep) (*coinbase.Sweep, error) {
		return sweep.Finish(version, startedAt)
	})
}

// changeSweep writes what change makes of the sweep, over the version read.
func (s *store) changeSweep(ctx context.Context, what string, change func(*coinbase.Sweep) (*coinbase.Sweep, error)) (*coinbase.Sweep, error) {
	return untilDecided(ctx, what, func() (*coinbase.Sweep, error) {
		stored, err := s.GetSweep(ctx)
		if err != nil {
			return nil, err
		}
		out, err := change(stored)
		if err != nil {
			return nil, err
		}
		if err := s.put(ctx, s.putOver(sweepItem(out), versionOf(stored.Version))); err != nil {
			return nil, err
		}
		return out, nil
	})
}

// untilDecided runs try until it returns anything but errLostRace, waiting
// between tries, or until maxWriteAttempts of them were lost. Each try reads
// afresh and decides from what it reads. what names the write in an error.
func untilDecided[T any](ctx context.Context, what string, try func() (T, error)) (T, error) {
	var (
		out     T
		err     error
		backoff = writeBackoffBase
	)
	for range maxWriteAttempts {
		if out, err = try(); !errors.Is(err, errLostRace) {
			return out, err
		}
		if err := wait(ctx, &backoff); err != nil {
			return out, err
		}
	}
	return out, fmt.Errorf("%s: exhausted retries: %w", what, err)
}

// wait sleeps for a jittered *backoff, doubling it up to writeBackoffMax for
// the next wait, or returns ctx's error should it end first.
func wait(ctx context.Context, backoff *time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(*backoff + rand.N(*backoff)):
	}
	*backoff = min(2**backoff, writeBackoffMax)
	return nil
}

// asLostRace returns err as an errLostRace when it says that a condition
// failed or that another transaction held an item, and as it is otherwise. A
// transaction cancelled for anything else (throttling, say) is not one.
func asLostRace(err error) error {
	var (
		failed   *types.ConditionalCheckFailedException
		conflict *types.TransactionConflictException
		canceled *types.TransactionCanceledException
	)
	switch {
	case errors.As(err, &failed), errors.As(err, &conflict):
		return fmt.Errorf("%w: %w", errLostRace, err)
	case errors.As(err, &canceled):
		for _, reason := range canceled.CancellationReasons {
			switch aws.ToString(reason.Code) {
			case codeConditionalCheckFailed, codeTransactionConflict:
				return fmt.Errorf("%w: %w", errLostRace, err)
			}
		}
	}
	return err
}

// get returns an item, strongly consistent, or nil when there is none.
func (s *store) get(ctx context.Context, key map[string]types.AttributeValue) (map[string]types.AttributeValue, error) {
	out, err := s.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(s.table),
		Key:            key,
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, err
	}
	if len(out.Item) == 0 {
		return nil, nil
	}
	return out.Item, nil
}

// snapshot returns the items as they stood at one moment, in the order of
// keys, nil for one that does not exist. It is errLostRace when a transaction
// was in flight on any of them.
func (s *store) snapshot(ctx context.Context, keys ...map[string]types.AttributeValue) ([]map[string]types.AttributeValue, error) {
	gets := make([]types.TransactGetItem, len(keys))
	for i, key := range keys {
		gets[i] = types.TransactGetItem{Get: &types.Get{TableName: aws.String(s.table), Key: key}}
	}
	out, err := s.client.TransactGetItems(ctx, &dynamodb.TransactGetItemsInput{TransactItems: gets})
	if err != nil {
		return nil, asLostRace(err)
	}
	if len(out.Responses) != len(keys) {
		return nil, fmt.Errorf("read of %d offramp records returned %d", len(keys), len(out.Responses))
	}
	items := make([]map[string]types.AttributeValue, len(keys))
	for i, response := range out.Responses {
		if len(response.Item) > 0 {
			items[i] = response.Item
		}
	}
	return items, nil
}

// transact writes all of writes or none, and is errLostRace when a condition
// failed or another transaction held one of the items.
func (s *store) transact(ctx context.Context, writes ...types.TransactWriteItem) error {
	_, err := s.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: writes})
	return asLostRace(err)
}

// put writes one item on its own, and is errLostRace as transact is.
func (s *store) put(ctx context.Context, put *types.Put) error {
	_, err := s.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                 put.TableName,
		Item:                      put.Item,
		ConditionExpression:       put.ConditionExpression,
		ExpressionAttributeNames:  put.ExpressionAttributeNames,
		ExpressionAttributeValues: put.ExpressionAttributeValues,
	})
	return asLostRace(err)
}

// readState is what a write of a record is conditioned on: the record as it
// was read.
type readState struct {
	// exists is unset for a record at version 0, which has no item.
	exists  bool
	version uint64
	// scheduled is set for a record in the due queue's tables, a bank account
	// or payout, whose nudges and due time are held as read too.
	scheduled bool
	nudges    uint64
	dueAt     *time.Time
}

func versionOf(version uint64) readState { return readState{exists: version > 0, version: version} }

func accountAsRead(a *coinbase.BankAccount) readState {
	return readState{exists: a.Version > 0, version: a.Version, scheduled: true, nudges: a.Nudges, dueAt: a.DueAt}
}

func payoutAsRead(p *coinbase.Payout) readState {
	return readState{exists: true, version: p.Version, scheduled: true, nudges: p.Nudges, dueAt: p.DueAt}
}

type condition struct {
	expression *string
	names      map[string]string
	values     map[string]types.AttributeValue
}

// condition holds while the item is as read. A nudge's read sets no version,
// which it does not look at.
func (r readState) condition() condition {
	c := condition{names: map[string]string{"#pk": attrPK}, values: map[string]types.AttributeValue{}}
	if !r.exists {
		c.expression = aws.String("attribute_not_exists(#pk)")
		return c
	}
	parts := []string{"attribute_exists(#pk)"}
	if r.version > 0 {
		parts = append(parts, "#version = :version")
		c.names["#version"] = attrVersion
		c.values[":version"] = avUint(r.version)
	}
	if r.scheduled {
		parts = append(parts, "#nudges = :readNudges")
		c.names["#nudges"] = attrNudges
		c.values[":readNudges"] = avUint(r.nudges)
		c.names["#due"] = attrDueAt
		if r.dueAt == nil {
			parts = append(parts, "attribute_not_exists(#due)")
		} else {
			parts = append(parts, "#due = :readDue")
			c.values[":readDue"] = avTime(*r.dueAt)
		}
	}
	c.expression = aws.String(strings.Join(parts, " AND "))
	return c
}

// putOver puts item over the record as read.
func (s *store) putOver(item map[string]types.AttributeValue, read readState) *types.Put {
	c := read.condition()
	put := &types.Put{
		TableName:                aws.String(s.table),
		Item:                     item,
		ConditionExpression:      c.expression,
		ExpressionAttributeNames: c.names,
	}
	if len(c.values) > 0 {
		put.ExpressionAttributeValues = c.values
	}
	return put
}

func userPK(userID *commonpb.UserId) string {
	return userPKPrefix + hex.EncodeToString(userID.GetValue())
}

func key(pk, sk string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{attrPK: avS(pk), attrSK: avS(sk)}
}

func userKey(userID *commonpb.UserId) map[string]types.AttributeValue {
	return key(userPK(userID), userSK)
}

func accountKey(userID *commonpb.UserId, id bankplaid.AccountID) map[string]types.AttributeValue {
	return key(userPK(userID), accountSKPrefix+id.String())
}

func payoutKey(userID *commonpb.UserId, id coinbase.PayoutID) map[string]types.AttributeValue {
	return key(userPK(userID), payoutSKPrefix+id.String())
}

func swapKey(id coinbase.SwapID) map[string]types.AttributeValue {
	return key(swapPKPrefix+id.String(), swapSK)
}

func coinbaseAccountKey(accountID string) map[string]types.AttributeValue {
	return key(coinbaseAccountPKPrefix+accountID, coinbaseAccountSK)
}

func transferKey(transferID string) map[string]types.AttributeValue {
	return key(transferPKPrefix+transferID, transferSK)
}

func sweepKey() map[string]types.AttributeValue { return key(sweepPK, sweepSK) }

// withKey returns attrs with the key's attributes added.
func withKey(key, attrs map[string]types.AttributeValue) map[string]types.AttributeValue {
	for name, av := range key {
		attrs[name] = av
	}
	return attrs
}

func userItem(u *coinbase.User) map[string]types.AttributeValue {
	item := withKey(userKey(u.UserID), map[string]types.AttributeValue{
		attrVersion: avUint(u.Version),
	})
	setS(item, attrCoinbaseAccountID, u.CoinbaseAccountID)
	if u.DepositAddress != "" {
		item[attrDepositAddress] = avS(u.DepositAddress)
		item[attrDepositAddressID] = avS(u.DepositAddressID)
		item[attrDepositActive] = avBool(u.DepositAddressActive)
	}
	setAchAgreement(item, u.Ach)
	return item
}

func userFromItem(item map[string]types.AttributeValue) (*coinbase.User, error) {
	d := &decoder{item: item}
	u := &coinbase.User{
		UserID:            d.user(),
		CoinbaseAccountID: d.optionalStr(attrCoinbaseAccountID),
		Ach:               d.achAgreement(),
		Version:           d.uint(attrVersion),
	}
	u.DepositAddress, u.DepositAddressID, u.DepositAddressActive = d.depositAddress()
	if d.err != nil {
		return nil, fmt.Errorf("stored offramp user: %w", d.err)
	}
	return u, nil
}

func accountItem(a *coinbase.BankAccount) map[string]types.AttributeValue {
	item := withKey(accountKey(a.UserID, a.ID), map[string]types.AttributeValue{
		attrLinkID:        avB(a.LinkID[:]),
		attrState:         avS(string(a.State)),
		attrEnableAttempt: avUint(a.EnableAttempt),
		attrCreatedAt:     avTime(a.CreatedAt),
		attrUpdatedAt:     avTime(a.UpdatedAt),
		attrVersion:       avUint(a.Version),
		attrNudges:        avUint(a.Nudges),
	})
	setS(item, attrPaymentMethodID, a.PaymentMethodID)
	setS(item, attrItemID, a.ItemID)
	setS(item, attrPlaidAccountID, a.PlaidAccountID)
	setS(item, attrRefusedBy, string(a.RefusedBy))
	setS(item, attrRefusal, a.Refusal)
	setAchVersion(item, a.Ach)
	setTime(item, attrEnablingUntil, a.EnablingUntil)
	setDue(item, queueAccount, a.DueAt)
	return item
}

func accountFromItem(item map[string]types.AttributeValue) (*coinbase.BankAccount, error) {
	d := &decoder{item: item}
	a := &coinbase.BankAccount{
		UserID:          d.user(),
		ID:              bankplaid.AccountID(d.keyID(attrSK, accountSKPrefix)),
		LinkID:          bankplaid.LinkID(d.id(attrLinkID)),
		State:           coinbase.BankAccountState(d.str(attrState)),
		PaymentMethodID: d.optionalStr(attrPaymentMethodID),
		ItemID:          d.optionalStr(attrItemID),
		PlaidAccountID:  d.optionalStr(attrPlaidAccountID),
		RefusedBy:       coinbase.RefusedBy(d.optionalStr(attrRefusedBy)),
		Refusal:         d.optionalStr(attrRefusal),
		Ach:             d.achVersion(),
		EnableAttempt:   d.uint(attrEnableAttempt),
		EnablingUntil:   d.optionalTime(attrEnablingUntil),
		DueAt:           d.due(queueAccount),
		Nudges:          d.uint(attrNudges),
		CreatedAt:       d.time(attrCreatedAt),
		UpdatedAt:       d.time(attrUpdatedAt),
		Version:         d.uint(attrVersion),
	}
	if d.err != nil {
		return nil, fmt.Errorf("stored offramp bank account %s: %w", d.str(attrSK), d.err)
	}
	return a, nil
}

func payoutItem(p *coinbase.Payout) map[string]types.AttributeValue {
	item := withKey(payoutKey(p.UserID, p.ID), map[string]types.AttributeValue{
		attrSwapID:             avB(p.SwapID[:]),
		attrAccountID:          avB(p.Account.ID[:]),
		attrLinkID:             avB(p.Account.LinkID[:]),
		attrAccountName:        avS(p.Account.Name),
		attrAccountMask:        avS(p.Account.Mask),
		attrAccountType:        avS(string(p.Account.Type)),
		attrAccountLinkedAt:    avTime(p.Account.LinkedAt),
		attrInstitutionID:      avS(p.Account.InstitutionID),
		attrInstitutionName:    avS(p.Account.InstitutionName),
		attrDepositAddress:     avS(p.DepositAddress),
		attrAmount:             avUint(p.AmountCents),
		attrRequesterIPAddress: avS(p.RequesterIPAddress),
		attrStatus:             avS(string(p.Status)),
		attrStep:               avS(string(p.Step)),
		attrWithdrawalAttempt:  avUint(p.WithdrawalAttempt),
		attrWalletAttempt:      avUint(p.WalletAttempt),
		attrStartedAt:          avTime(p.StartedAt),
		attrUpdatedAt:          avTime(p.UpdatedAt),
		attrVersion:            avUint(p.Version),
		attrNudges:             avUint(p.Nudges),
	})
	setS(item, attrDepositTransferID, p.DepositTransferID)
	setS(item, attrWithdrawalTransferID, p.WithdrawalTransferID)
	setS(item, attrReturnTransferID, p.ReturnTransferID)
	setS(item, attrWalletTransferID, p.WalletTransferID)
	setS(item, attrReturnReason, string(p.ReturnReason))
	setUint(item, attrBankAmount, p.BankAmountCents)
	setUint(item, attrReturnedAmount, p.ReturnedAmountCents)
	setDue(item, queuePayout, p.DueAt)
	return item
}

func payoutFromItem(item map[string]types.AttributeValue) (*coinbase.Payout, error) {
	d := &decoder{item: item}
	p := &coinbase.Payout{
		ID:     coinbase.PayoutID(d.keyID(attrSK, payoutSKPrefix)),
		UserID: d.user(),
		SwapID: coinbase.SwapID(d.swapID(attrSwapID)),
		Account: coinbase.PaidAccount{
			ID:              bankplaid.AccountID(d.id(attrAccountID)),
			LinkID:          bankplaid.LinkID(d.id(attrLinkID)),
			Name:            d.str(attrAccountName),
			Mask:            d.str(attrAccountMask),
			Type:            bankplaid.AccountType(d.str(attrAccountType)),
			LinkedAt:        d.time(attrAccountLinkedAt),
			InstitutionID:   d.str(attrInstitutionID),
			InstitutionName: d.str(attrInstitutionName),
		},
		DepositAddress:       d.str(attrDepositAddress),
		AmountCents:          d.uint(attrAmount),
		RequesterIPAddress:   d.str(attrRequesterIPAddress),
		Status:               coinbase.PayoutStatus(d.str(attrStatus)),
		Step:                 coinbase.PayoutStep(d.str(attrStep)),
		DepositTransferID:    d.optionalStr(attrDepositTransferID),
		WithdrawalTransferID: d.optionalStr(attrWithdrawalTransferID),
		ReturnTransferID:     d.optionalStr(attrReturnTransferID),
		WalletTransferID:     d.optionalStr(attrWalletTransferID),
		WithdrawalAttempt:    d.uint(attrWithdrawalAttempt),
		WalletAttempt:        d.uint(attrWalletAttempt),
		BankAmountCents:      d.optionalUint(attrBankAmount),
		ReturnedAmountCents:  d.optionalUint(attrReturnedAmount),
		ReturnReason:         coinbase.ReturnReason(d.optionalStr(attrReturnReason)),
		StartedAt:            d.time(attrStartedAt),
		UpdatedAt:            d.time(attrUpdatedAt),
		DueAt:                d.due(queuePayout),
		Nudges:               d.uint(attrNudges),
		Version:              d.uint(attrVersion),
	}
	if d.err != nil {
		return nil, fmt.Errorf("stored payout %s: %w", d.str(attrSK), d.err)
	}
	return p, nil
}

// payoutLookupFromItem decodes a lookup that names a payout: of a swap or a
// withdrawal.
func payoutLookupFromItem(item map[string]types.AttributeValue) (*commonpb.UserId, coinbase.PayoutID, error) {
	d := &decoder{item: item}
	owner := &commonpb.UserId{Value: d.bytes(attrUserID)}
	id := coinbase.PayoutID(d.id(attrPayoutID))
	if d.err != nil {
		return nil, coinbase.PayoutID{}, fmt.Errorf("stored payout lookup %s: %w", d.str(attrPK), d.err)
	}
	return owner, id, nil
}

func sweepItem(sweep *coinbase.Sweep) map[string]types.AttributeValue {
	item := withKey(sweepKey(), map[string]types.AttributeValue{
		attrVersion: avUint(sweep.Version),
	})
	setTime(item, attrLastStartedAt, sweep.LastStartedAt)
	setTime(item, attrHeldUntil, sweep.HeldUntil)
	return item
}

func sweepFromItem(item map[string]types.AttributeValue) (*coinbase.Sweep, error) {
	d := &decoder{item: item}
	sweep := &coinbase.Sweep{
		LastStartedAt: d.optionalTime(attrLastStartedAt),
		HeldUntil:     d.optionalTime(attrHeldUntil),
		Version:       d.uint(attrVersion),
	}
	if d.err != nil {
		return nil, fmt.Errorf("stored transfer sweep: %w", d.err)
	}
	return sweep, nil
}

// setS sets a string attribute that is absent when empty.
func setS(item map[string]types.AttributeValue, attr, v string) {
	if v != "" {
		item[attr] = avS(v)
	}
}

func setUint(item map[string]types.AttributeValue, attr string, v *uint64) {
	if v != nil {
		item[attr] = avUint(*v)
	}
}

func setTime(item map[string]types.AttributeValue, attr string, t *time.Time) {
	if t != nil {
		item[attr] = avTime(*t)
	}
}

func setAchAgreement(item map[string]types.AttributeValue, ach *coinbase.AchAgreement) {
	if ach != nil {
		version := ach.Version()
		setAchVersion(item, &version)
		item[attrAchIPAddress] = avS(ach.IPAddress)
		item[attrAchUserAgent] = avS(ach.UserAgent)
	}
}

func setAchVersion(item map[string]types.AttributeValue, ach *coinbase.AchVersion) {
	if ach != nil {
		item[attrAchVersionID] = avS(ach.VersionID)
		item[attrAchAgreedAt] = avTime(ach.AgreedAt)
	}
}

// setDue sets the index attributes of a record due at due in queue, and
// leaves them out of one that is not due.
func setDue(item map[string]types.AttributeValue, queue string, due *time.Time) {
	if due != nil {
		item[attrDueQueue] = avS(queue)
		item[attrDueAt] = avTime(*due)
	}
}

// decoder reads the attributes of an item, keeping the first thing wrong in
// err and returning zero values from then on. It names attributes and never
// their values.
type decoder struct {
	item map[string]types.AttributeValue
	err  error
}

func (d *decoder) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf(format, args...)
	}
}

func (d *decoder) has(attr string) bool {
	_, ok := d.item[attr]
	return ok
}

func attribute[T types.AttributeValue](d *decoder, attr string) (T, bool) {
	av, ok := d.item[attr].(T)
	if !ok {
		d.fail("%s is missing or not of type %T", attr, av)
	}
	return av, ok
}

func (d *decoder) str(attr string) string {
	if av, ok := attribute[*types.AttributeValueMemberS](d, attr); ok {
		return av.Value
	}
	return ""
}

// optionalStr reads a string that is absent when empty.
func (d *decoder) optionalStr(attr string) string {
	if !d.has(attr) {
		return ""
	}
	s := d.str(attr)
	if s == "" {
		d.fail("%s is empty", attr)
	}
	return s
}

func (d *decoder) bytes(attr string) []byte {
	if av, ok := attribute[*types.AttributeValueMemberB](d, attr); ok {
		return av.Value
	}
	return nil
}

func (d *decoder) boolean(attr string) bool {
	if av, ok := attribute[*types.AttributeValueMemberBOOL](d, attr); ok {
		return av.Value
	}
	return false
}

func (d *decoder) number(attr string) string {
	if av, ok := attribute[*types.AttributeValueMemberN](d, attr); ok {
		return av.Value
	}
	return "0"
}

func (d *decoder) uint(attr string) uint64 {
	n, err := strconv.ParseUint(d.number(attr), 10, 64)
	if err != nil {
		d.fail("%s: %w", attr, err)
	}
	return n
}

func (d *decoder) optionalUint(attr string) *uint64 {
	if !d.has(attr) {
		return nil
	}
	n := d.uint(attr)
	return &n
}

func (d *decoder) time(attr string) time.Time {
	n, err := strconv.ParseInt(d.number(attr), 10, 64)
	if err != nil {
		d.fail("%s: %w", attr, err)
	}
	return time.Unix(0, n).UTC()
}

func (d *decoder) optionalTime(attr string) *time.Time {
	if !d.has(attr) {
		return nil
	}
	t := d.time(attr)
	return &t
}

// due reads the due time of a record of queue, which has the index
// attributes both or neither.
func (d *decoder) due(queue string) *time.Time {
	if d.has(attrDueQueue) != d.has(attrDueAt) {
		d.fail("%s and %s are not both there or both absent", attrDueQueue, attrDueAt)
		return nil
	}
	if !d.has(attrDueAt) {
		return nil
	}
	if q := d.str(attrDueQueue); q != queue {
		d.fail("%s is %q, not %q", attrDueQueue, q, queue)
	}
	return d.optionalTime(attrDueAt)
}

// achAgreement reads a user's ACH agreement: its four attributes all there,
// or none.
func (d *decoder) achAgreement() *coinbase.AchAgreement {
	if !d.allOrNone(attrAchVersionID, attrAchAgreedAt, attrAchIPAddress, attrAchUserAgent) {
		return nil
	}
	return &coinbase.AchAgreement{
		VersionID: d.str(attrAchVersionID),
		AgreedAt:  d.time(attrAchAgreedAt),
		IPAddress: d.str(attrAchIPAddress),
		UserAgent: d.str(attrAchUserAgent),
	}
}

// depositAddress reads a user's deposit address, its ID and whether it is
// active: all three there, or none.
func (d *decoder) depositAddress() (address, id string, active bool) {
	if !d.allOrNone(attrDepositAddress, attrDepositAddressID, attrDepositActive) {
		return "", "", false
	}
	return d.optionalStr(attrDepositAddress), d.optionalStr(attrDepositAddressID), d.boolean(attrDepositActive)
}

// achVersion reads what a bank account keeps of an ACH agreement: its two
// attributes both there, or neither, and nothing of where it was made.
func (d *decoder) achVersion() *coinbase.AchVersion {
	if d.has(attrAchIPAddress) || d.has(attrAchUserAgent) {
		d.fail("%s or %s on a bank account", attrAchIPAddress, attrAchUserAgent)
		return nil
	}
	if !d.allOrNone(attrAchVersionID, attrAchAgreedAt) {
		return nil
	}
	return &coinbase.AchVersion{VersionID: d.str(attrAchVersionID), AgreedAt: d.time(attrAchAgreedAt)}
}

// allOrNone reports whether all of attrs are there, failing d when some are
// and some are not.
func (d *decoder) allOrNone(attrs ...string) bool {
	there := 0
	for _, attr := range attrs {
		if d.has(attr) {
			there++
		}
	}
	if there != 0 && there != len(attrs) {
		d.fail("%s are not all there or all absent", strings.Join(attrs, ", "))
	}
	return there == len(attrs)
}

// id reads an attribute that is a 16-byte ID.
func (d *decoder) id(attr string) [16]byte {
	b := d.bytes(attr)
	if len(b) != 16 {
		d.fail("%s holds an id of %d bytes", attr, len(b))
		return [16]byte{}
	}
	return [16]byte(b)
}

func (d *decoder) swapID(attr string) [32]byte {
	b := d.bytes(attr)
	if len(b) != 32 {
		d.fail("%s holds a swap id of %d bytes", attr, len(b))
		return [32]byte{}
	}
	return [32]byte(b)
}

// keyID reads a key that is a prefix and a 16-byte ID, hex.
func (d *decoder) keyID(attr, prefix string) [16]byte {
	suffix, ok := strings.CutPrefix(d.str(attr), prefix)
	if !ok {
		d.fail("%s does not start with %q", attr, prefix)
		return [16]byte{}
	}
	b, err := hex.DecodeString(suffix)
	if err != nil || len(b) != 16 {
		d.fail("%s does not end with an id of 16 bytes", attr)
		return [16]byte{}
	}
	return [16]byte(b)
}

// user reads the user whose partition an item is in.
func (d *decoder) user() *commonpb.UserId {
	id := d.keyID(attrPK, userPKPrefix)
	return &commonpb.UserId{Value: id[:]}
}

func avS(v string) types.AttributeValue  { return &types.AttributeValueMemberS{Value: v} }
func avB(v []byte) types.AttributeValue  { return &types.AttributeValueMemberB{Value: v} }
func avBool(v bool) types.AttributeValue { return &types.AttributeValueMemberBOOL{Value: v} }
func avUint(v uint64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatUint(v, 10)}
}
func avTime(t time.Time) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(t.UnixNano(), 10)}
}
