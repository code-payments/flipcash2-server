package coinbase

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/mr-tron/base58"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/model"
)

const (
	// MaxAchVersionIDLength is the longest ACH authorization version ID, in
	// characters, as AchAuthorization.version_id allows.
	MaxAchVersionIDLength = 64

	// MaxCoinbaseIDLength is the longest Coinbase ID kept, in bytes.
	MaxCoinbaseIDLength = 128

	// MaxRefusalLength is the longest refusal code, in bytes.
	MaxRefusalLength = 64

	// MaxStepLength is the longest Payout.Step, in bytes.
	MaxStepLength = 64

	// MaxItemIDLength is the longest Plaid Item ID kept, in bytes, and
	// MaxPlaidAccountIDLength the longest Plaid account ID. Plaid's are far
	// shorter; bank linking takes any it is given.
	MaxItemIDLength         = 256
	MaxPlaidAccountIDLength = 256

	// MaxUserAgentLength is the longest user agent kept with an ACH
	// agreement, in bytes: far more than an app's or a browser's, and short
	// of what a request may carry.
	MaxUserAgentLength = 512
)

var (
	// coinbaseIDPattern is the shape of every Coinbase ID kept: a type and a
	// UUID, as in "transfer_<uuid>". It is checked loosely, since the payments
	// client keeps the exact form of each type to itself, and only so that no
	// text of another kind is ever kept as one.
	coinbaseIDPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

	// refusalPattern is the shape of a refusal code: Plaid's error codes and
	// Coinbase's error types fit it, and no sentence does.
	refusalPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)
)

// ErrInvalidRecord is wrapped, with what is wrong, by every refusal to store
// something malformed. Nothing is written.
var ErrInvalidRecord = errors.New("invalid offramp record")

// PayoutID identifies a Payout. It is a UUID of version 7 made when the payout
// is started (NewPayoutID), so it begins with the millisecond the payout
// started at, and payouts in the order of their IDs are in the order they were
// started. That is the order Store.ListPayouts lists them in.
type PayoutID [16]byte

// NewPayoutID returns a new ID for a payout started at startedAt: a UUID of
// version 7 whose first 48 bits are startedAt in milliseconds since the Unix
// epoch, and whose 74 bits after the version and variant are random. Payouts
// started in the same millisecond are in no particular order.
//
// It takes the time rather than reading the clock, so that the ID agrees with
// Payout.StartedAt, which a store checks (see Payout.Validate).
func NewPayoutID(startedAt time.Time) PayoutID {
	id := PayoutID(uuid.New()) // version 4: random, with the variant set
	var ms [8]byte
	binary.BigEndian.PutUint64(ms[:], uint64(startedAt.UnixMilli()))
	copy(id[:6], ms[2:])
	id[6] = 0x70 | id[6]&0x0f
	return id
}

// Time returns the millisecond the payout was started at, as its ID has it.
func (id PayoutID) Time() time.Time {
	var ms [8]byte
	copy(ms[2:], id[:6])
	return time.UnixMilli(int64(binary.BigEndian.Uint64(ms[:]))).UTC()
}

func (id PayoutID) String() string { return hex.EncodeToString(id[:]) }

// validate reports whether id is a payout ID made for a payout started at
// startedAt.
func (id PayoutID) validate(startedAt time.Time) error {
	u := uuid.UUID(id)
	switch {
	case u.Version() != 7 || u.Variant() != uuid.RFC4122:
		return fmt.Errorf("%w: payout id is not a uuid of version 7", ErrInvalidRecord)
	case startedAt.IsZero() || startedAt.UnixMilli() < 0 || startedAt.UnixMilli() >= 1<<48:
		return fmt.Errorf("%w: start time out of range", ErrInvalidRecord)
	case !id.Time().Equal(time.UnixMilli(startedAt.UnixMilli())):
		return fmt.Errorf("%w: payout id is not of the start time", ErrInvalidRecord)
	}
	return nil
}

// SwapID identifies the OCP swap that is a payout's source (see
// PayoutSource.swap_id).
type SwapID [32]byte

func (id SwapID) String() string { return hex.EncodeToString(id[:]) }

// AchAgreement is a user agreeing to an ACH authorization: which text, when,
// and the IP address and user agent of the request they agreed in. It is
// what Coinbase's ACH authorization on a payment method describes (see
// payments.AchAuthorization), all of it of the moment the user agreed, so an
// enable sends the user's latest agreement as it is kept, and not anything of
// its own request.
type AchAgreement struct {
	// VersionID is the text's AchAuthorization.version_id, 1 to
	// MaxAchVersionIDLength characters.
	VersionID string
	AgreedAt  time.Time

	// IPAddress is the IP address the request came from, IPv4 or IPv6, as
	// text, kept as it was given; it is checked as the payments client
	// checks it (see Payout.RequesterIPAddress). UserAgent is the request's
	// user agent, kept as it was given: not blank, UTF-8, and at most
	// MaxUserAgentLength bytes.
	IPAddress string
	UserAgent string
}

// Validate reports whether a can be recorded. Every refusal wraps
// ErrInvalidRecord.
func (a AchAgreement) Validate() error {
	if err := a.Version().Validate(); err != nil {
		return err
	}
	switch {
	case !isIPAddress(a.IPAddress):
		return fmt.Errorf("%w: ach agreement ip address is not an ip address", ErrInvalidRecord)
	case !validUserAgent(a.UserAgent):
		return fmt.Errorf("%w: ach agreement user agent must be 1 to %d bytes of utf-8, not blank", ErrInvalidRecord, MaxUserAgentLength)
	}
	return nil
}

// Version returns which authorization a is of, and when it was agreed to:
// what a bank account enabled under it keeps of it.
func (a AchAgreement) Version() AchVersion {
	return AchVersion{VersionID: a.VersionID, AgreedAt: a.AgreedAt}
}

// AchVersion is which ACH authorization a user agreed to, and when: an
// AchAgreement without the request it was made in. It is what a bank account
// keeps of the agreement it was enabled under (BankAccount.Ach).
type AchVersion struct {
	// VersionID is as AchAgreement's.
	VersionID string
	AgreedAt  time.Time
}

// Validate reports whether v can be recorded. Every refusal wraps
// ErrInvalidRecord.
func (v AchVersion) Validate() error {
	switch n := utf8.RuneCountInString(v.VersionID); {
	case n == 0 || n > MaxAchVersionIDLength || !utf8.ValidString(v.VersionID):
		return fmt.Errorf("%w: ach version id must be 1 to %d characters", ErrInvalidRecord, MaxAchVersionIDLength)
	case v.AgreedAt.IsZero():
		return fmt.Errorf("%w: zero ach agreement time", ErrInvalidRecord)
	}
	return nil
}

// User is what is kept of a user for payouts, beside their bank accounts and
// payouts.
type User struct {
	UserID *commonpb.UserId

	// CoinbaseAccountID is the user's account at Coinbase, which their
	// payouts pass through; empty until it is opened. Once set it never
	// changes (see Store.SetCoinbaseAccount).
	CoinbaseAccountID string

	// DepositAddress is the Solana address at Coinbase that credits the
	// account, as Coinbase gives it: base58 of 32 bytes, an owner address and
	// not a token account. DepositAddressID is Coinbase's ID for it. Both are
	// empty until it is made, are set as soon as it is, active or not, and
	// once set they never change (see Store.SetDepositAddress).
	DepositAddress   string
	DepositAddressID string

	// DepositAddressActive is whether Coinbase has said the deposit address
	// is active, the one status in which money sent to it is sure to be
	// credited; false while there is none. Once set it never goes back (see
	// Store.MarkDepositAddressActive). Only an active address is shown to the
	// user, or paid to (see Store.CreatePayout).
	DepositAddressActive bool

	// Ach is the ACH authorization the user last agreed to, with the IP
	// address and user agent they agreed from, which enabling a bank account
	// sends Coinbase; nil until they first agree. It is the latest agreement,
	// not the last recorded, and is replaced whole by a later one (see
	// AgreeAch).
	Ach *AchAgreement

	// Version counts the changes to the user, from 1 for the first; it is 0
	// on a user nothing is recorded for (see NewUser).
	Version uint64
}

// NewUser returns a user nothing is recorded for, at Version 0: what a store
// starts from when it holds no record of the user.
func NewUser(userID *commonpb.UserId) *User {
	return &User{UserID: proto.Clone(userID).(*commonpb.UserId)}
}

// AgreeAch returns u once the user agrees to ach, and whether that changes it.
// It does not change u.
//
// An agreement is recorded when it is the user's first, or later than the one
// recorded, which it replaces whole, its IP address and user agent with it.
// One at or before it changes nothing, so agreements recorded out of order
// leave the latest, and one recorded again is a no-op.
//
// It and the other methods of a stored record that return it changed are the
// one place each change is decided, for every Store. Each moves the version by
// one on a change, and never otherwise.
func (u *User) AgreeAch(ach AchAgreement) (*User, bool, error) {
	if err := ach.Validate(); err != nil {
		return nil, false, err
	}
	if u.Ach != nil && !ach.AgreedAt.After(u.Ach.AgreedAt) {
		return u.Clone(), false, nil
	}
	out := u.Clone()
	out.Ach = &ach
	out.Version++
	return out, true, nil
}

// SetCoinbaseAccount returns u with its Coinbase account set, and whether that
// changes it: it does once, and the same account again changes nothing. Any
// other is ErrAlreadySet.
func (u *User) SetCoinbaseAccount(accountID string) (*User, bool, error) {
	if err := validateCoinbaseID("coinbase account id", accountID); err != nil {
		return nil, false, err
	}
	switch u.CoinbaseAccountID {
	case accountID:
		return u.Clone(), false, nil
	case "":
		out := u.Clone()
		out.CoinbaseAccountID = accountID
		out.Version++
		return out, true, nil
	}
	return nil, false, ErrAlreadySet
}

// SetDepositAddress returns u with its deposit address set, active or not,
// and whether that changes it: it does once. The same address and ID again
// change nothing, unless they come active while u's is not active yet, which
// marks it active as MarkDepositAddressActive does: an address is never
// marked not active again. Any other address is ErrAlreadySet. It is
// ErrNoCoinbaseAccount for a user whose Coinbase account is not set, since the
// address is that account's.
func (u *User) SetDepositAddress(address, addressID string, active bool) (*User, bool, error) {
	if !isSolanaAddress(address) {
		return nil, false, fmt.Errorf("%w: deposit address is not a solana address", ErrInvalidRecord)
	}
	if err := validateCoinbaseID("deposit address id", addressID); err != nil {
		return nil, false, err
	}
	switch {
	case u.CoinbaseAccountID == "":
		return nil, false, ErrNoCoinbaseAccount
	case u.DepositAddress == "" && u.DepositAddressID == "":
		out := u.Clone()
		out.DepositAddress, out.DepositAddressID, out.DepositAddressActive = address, addressID, active
		out.Version++
		return out, true, nil
	case u.DepositAddress != address || u.DepositAddressID != addressID:
		return nil, false, ErrAlreadySet
	case active:
		return u.MarkDepositAddressActive(address, addressID)
	}
	return u.Clone(), false, nil
}

// MarkDepositAddressActive returns u with its deposit address marked active,
// and whether that changes it: it does once, and again changes nothing. It is
// ErrDepositAddressMismatch for an address or ID that is not u's, or when u
// has none.
func (u *User) MarkDepositAddressActive(address, addressID string) (*User, bool, error) {
	if u.DepositAddress == "" || u.DepositAddress != address || u.DepositAddressID != addressID {
		return nil, false, ErrDepositAddressMismatch
	}
	if u.DepositAddressActive {
		return u.Clone(), false, nil
	}
	out := u.Clone()
	out.DepositAddressActive = true
	out.Version++
	return out, true, nil
}

// Clone returns a deep copy of u, or nil for a nil u.
func (u *User) Clone() *User {
	if u == nil {
		return nil
	}
	c := *u
	c.UserID = proto.Clone(u.UserID).(*commonpb.UserId)
	if u.Ach != nil {
		ach := *u.Ach
		c.Ach = &ach
	}
	return &c
}

// BankAccountState is where one of a user's bank accounts stands for payouts.
// The values are stored as they are. They are PayoutAccount.Status's.
type BankAccountState string

const (
	// BankAccountNotEnabled has to be enabled before payouts can be made to
	// it: it never was, or no longer is. It keeps no payment method (see
	// "Linking the bank again" in the package comment).
	BankAccountNotEnabled BankAccountState = "not_enabled"
	// BankAccountEnabled can be paid, through its PaymentMethodID.
	BankAccountEnabled BankAccountState = "enabled"
	// BankAccountRefused was refused, by RefusedBy, for good.
	BankAccountRefused BankAccountState = "refused"
	// BankAccountNeedsRepair has a payment method Coinbase can no longer use
	// for now.
	BankAccountNeedsRepair BankAccountState = "needs_repair"
	// BankAccountRelinkRequired cannot be enabled on the Plaid connection of
	// its ItemID under its PlaidAccountID, ever: Coinbase can never use its
	// payment method from there, or the processor token of the account there
	// made a payment method that was never recorded. Its bank has to be linked
	// again, on a new connection, unless Plaid gives the account another ID
	// on the same one first.
	BankAccountRelinkRequired BankAccountState = "relink_required"
)

func (s BankAccountState) valid() bool {
	switch s {
	case BankAccountNotEnabled, BankAccountEnabled, BankAccountRefused, BankAccountNeedsRepair, BankAccountRelinkRequired:
		return true
	}
	return false
}

// RefusedBy is who refused a bank account. The values are stored as they are.
type RefusedBy string

const (
	// RefusedByPlaid: Plaid will not let Coinbase reach the account.
	RefusedByPlaid RefusedBy = "plaid"
	// RefusedByCoinbase: Coinbase refused the account itself.
	RefusedByCoinbase RefusedBy = "coinbase"
)

// BankAccount is where one of a user's linked bank accounts stands for
// payouts. The account itself, its name and its bank, is bank linking's (see
// bankplaid.Links): only what payouts add to it is kept here. A user's account
// with no record has never been enabled, and is BankAccountNotEnabled.
type BankAccount struct {
	UserID *commonpb.UserId
	// ID is the account's in bank linking, and LinkID the link it is on,
	// which is its for good: an account ID is never reused, and a link keeps
	// its ID when it is carried over.
	ID     bankplaid.AccountID
	LinkID bankplaid.LinkID

	State BankAccountState

	// PaymentMethodID is Coinbase's payment method for the account, from the
	// last time it was enabled; empty when it never was. It is set while the
	// account is BankAccountEnabled or BankAccountNeedsRepair, may be kept
	// while it is BankAccountRefused or BankAccountRelinkRequired, and is
	// never kept while it is BankAccountNotEnabled.
	PaymentMethodID string

	// ItemID is the Plaid connection (Item) the payment method was made on,
	// and PlaidAccountID Plaid's ID of the account there: the
	// bankplaid.ProcessorToken.ItemID and PlaidAccountID of the enable that
	// made it, which name the token. Both are set while PaymentMethodID is,
	// and go with it: an enable sets all three, a later one replaces all
	// three, a refusal keeps them, and only an update dropping the payment
	// method drops the two, which it must.
	//
	// The one other account that has them is BankAccountRelinkRequired, which
	// always does, with or without a payment method: the connection the
	// account cannot be enabled on, and its ID there, whose processor token
	// made a payment method Coinbase can never use, or one never recorded. A
	// payment method such an account keeps was made from that token, so an
	// enable that finds it must be linked again from another token drops the
	// one it had, and a refusal of one with no payment method drops the two.
	//
	// They are what tells that the account must be enabled again after its
	// token changed: when its link moved to another connection, as a link
	// carried over does while keeping its ID, or when Plaid gave the account
	// another ID on the same connection, as it may at a bank with tokenized
	// account numbers, while bank linking keeps the account's ID (see
	// bankplaid.ReconcileAccounts). Either way the payment method was made
	// with a token that stops working. A reader compares them with the link's
	// current bankplaid.BankLink.ItemID and the account's current
	// bankplaid.SharedAccount.PlaidAccountID; an enabled account with either
	// not the link's is to be enabled again before it is paid, and so is one
	// that had to be linked again. Both are identifiers, not secrets, and are
	// kept in plain text as bank linking keeps them.
	ItemID         string
	PlaidAccountID string

	// RefusedBy and Refusal are set exactly while the account is
	// BankAccountRefused: who refused it, and a short code saying why, at most
	// MaxRefusalLength letters, digits, dots, dashes and underscores, such as
	// Coinbase's error type or Plaid's error code. It is never a provider's
	// message, which can quote what was submitted.
	RefusedBy RefusedBy
	Refusal   string

	// Ach is the ACH authorization the account was last enabled under, and
	// when the user agreed to it; set while it is BankAccountEnabled, and may
	// be kept after. Where they agreed from is the user's agreement's, and
	// is not kept here.
	Ach *AchVersion

	// EnableAttempt counts the times the enabling lease was taken, from 1,
	// which tells an enable whether the lease is still its own (see
	// Store.TakeEnableLease). A record deleted and taken again counts from 1
	// again. EnablingUntil is when the lease of the enable under way ends;
	// nil when none is under way.
	EnableAttempt uint64
	EnablingUntil *time.Time

	// DueAt is when the worker next has something to do with the account,
	// nil for nothing: it is in the due queue exactly while it is set (see
	// Store.GetBankAccountsDue). An enabled account with nothing wrong is
	// not.
	DueAt *time.Time
	// Nudges counts the nudges the account has had (see
	// Store.NudgeBankAccount). It is the store's, like Version: an update
	// compares it with the stored one, to keep a nudge made since the
	// account was read.
	Nudges uint64

	CreatedAt time.Time
	// UpdatedAt is when the account last changed. Its due time alone moving
	// is not a change.
	UpdatedAt time.Time

	// Version counts the changes to the account, from 1; it is 0 on one
	// nothing is recorded for (see NewBankAccount). The lease taken or let go
	// is a change; the due time moving alone is not.
	Version uint64
}

// NewBankAccount returns an account nothing is recorded for, as of now, at
// Version 0: what a store starts from when it holds no record of the account.
func NewBankAccount(userID *commonpb.UserId, id bankplaid.AccountID, linkID bankplaid.LinkID, now time.Time) *BankAccount {
	return &BankAccount{
		UserID:    proto.Clone(userID).(*commonpb.UserId),
		ID:        id,
		LinkID:    linkID,
		State:     BankAccountNotEnabled,
		CreatedAt: now,
		UpdatedAt: now,
	}
}

// Validate reports whether a can be recorded. Every refusal wraps
// ErrInvalidRecord.
func (a *BankAccount) Validate() error {
	if err := ValidateAccountKey(a.UserID, a.ID); err != nil {
		return err
	}
	refused := a.State == BankAccountRefused
	switch {
	case a.LinkID == bankplaid.LinkID{}:
		return fmt.Errorf("%w: no bank link id", ErrInvalidRecord)
	case !a.State.valid():
		return fmt.Errorf("%w: bank account state %q", ErrInvalidRecord, a.State)
	case (a.State == BankAccountEnabled || a.State == BankAccountNeedsRepair) && a.PaymentMethodID == "":
		return fmt.Errorf("%w: bank account %s has no payment method", ErrInvalidRecord, a.State)
	case a.State == BankAccountNotEnabled && a.PaymentMethodID != "":
		return fmt.Errorf("%w: a bank account not enabled keeps no payment method", ErrInvalidRecord)
	case (a.ItemID != "") != (a.PaymentMethodID != "" || a.State == BankAccountRelinkRequired):
		return fmt.Errorf("%w: a bank account has a plaid item id exactly while it has a payment method or must be linked again", ErrInvalidRecord)
	case (a.PlaidAccountID != "") != (a.ItemID != ""):
		return fmt.Errorf("%w: a bank account has a plaid account id exactly while it has a plaid item id", ErrInvalidRecord)
	case a.State == BankAccountEnabled && a.Ach == nil:
		return fmt.Errorf("%w: enabled bank account has no ach agreement", ErrInvalidRecord)
	case refused != (a.RefusedBy != "") || refused != (a.Refusal != ""):
		return fmt.Errorf("%w: a bank account has a refusal exactly while refused", ErrInvalidRecord)
	case a.EnablingUntil != nil && a.EnablingUntil.IsZero(), a.DueAt != nil && a.DueAt.IsZero():
		return fmt.Errorf("%w: zero time", ErrInvalidRecord)
	case a.CreatedAt.IsZero():
		return fmt.Errorf("%w: zero creation time", ErrInvalidRecord)
	}
	if a.PaymentMethodID != "" {
		if err := validateCoinbaseID("payment method id", a.PaymentMethodID); err != nil {
			return err
		}
	}
	if a.ItemID != "" {
		if err := validateConnection(a.ItemID, a.PlaidAccountID); err != nil {
			return err
		}
	}
	if a.Ach != nil {
		if err := a.Ach.Validate(); err != nil {
			return err
		}
	}
	if refused {
		return validateRefusal(a.RefusedBy, a.Refusal)
	}
	return nil
}

// TakeLease returns a with its enabling lease taken until until, as of now,
// for the next attempt (see Store.TakeEnableLease). It is ErrLeaseHeld while
// another lease has not ended by now. linkID is the link the account is on,
// which is a's for good.
func (a *BankAccount) TakeLease(linkID bankplaid.LinkID, now, until time.Time) (*BankAccount, error) {
	switch {
	case linkID == bankplaid.LinkID{}:
		return nil, fmt.Errorf("%w: no bank link id", ErrInvalidRecord)
	case linkID != a.LinkID:
		return nil, fmt.Errorf("%w: bank account is on another link", ErrInvalidRecord)
	case !until.After(now):
		return nil, fmt.Errorf("%w: lease ends before it starts", ErrInvalidRecord)
	case a.EnablingUntil != nil && a.EnablingUntil.After(now):
		return nil, ErrLeaseHeld
	}
	out := a.Clone()
	out.EnableAttempt++
	out.EnablingUntil = &until
	out.UpdatedAt = now
	out.Version++
	return out, nil
}

// EnableOutcome is what an enable learned of a bank account, one of three:
//
//   - that Coinbase enabled it, with PaymentMethodID, the ItemID of the Plaid
//     connection it was made on and the PlaidAccountID of the account there
//     (see BankAccount.ItemID), and Ach, the version of the user's agreement
//     it was enabled under (AchAgreement.Version);
//   - that it was refused, with RefusedBy and Refusal;
//   - or that its bank must be linked again (RelinkRequired), with the
//     ItemID and PlaidAccountID of the processor token that made a payment
//     method that was never recorded (see BankAccountRelinkRequired).
//
// Exactly one of the three is set.
type EnableOutcome struct {
	PaymentMethodID string
	ItemID          string
	PlaidAccountID  string
	Ach             AchVersion

	RefusedBy RefusedBy
	Refusal   string

	RelinkRequired bool
}

// Validate reports whether o can be recorded. Every refusal wraps
// ErrInvalidRecord.
func (o *EnableOutcome) Validate() error {
	enabled, refused := o.PaymentMethodID != "", o.RefusedBy != "" || o.Refusal != ""
	kinds := 0
	for _, set := range []bool{enabled, refused, o.RelinkRequired} {
		if set {
			kinds++
		}
	}
	switch {
	case kinds != 1:
		return fmt.Errorf("%w: an enable outcome is enabled, refused or relink required", ErrInvalidRecord)
	case refused:
		if o.Ach != (AchVersion{}) || o.ItemID != "" || o.PlaidAccountID != "" {
			return fmt.Errorf("%w: a refusal has no ach agreement, plaid item id or plaid account id", ErrInvalidRecord)
		}
		return validateRefusal(o.RefusedBy, o.Refusal)
	case o.RelinkRequired:
		if o.Ach != (AchVersion{}) {
			return fmt.Errorf("%w: a relink required outcome has no ach agreement", ErrInvalidRecord)
		}
		return validateConnection(o.ItemID, o.PlaidAccountID)
	}
	if err := validateCoinbaseID("payment method id", o.PaymentMethodID); err != nil {
		return err
	}
	if err := validateConnection(o.ItemID, o.PlaidAccountID); err != nil {
		return err
	}
	return o.Ach.Validate()
}

// FinishEnable returns a with the outcome of the enable that holds its lease
// recorded, as of now, and the lease let go. version is the account's as the
// lease was taken: ErrStale is returned when that is not a's, or a holds no
// lease (see Store.FinishEnable).
func (a *BankAccount) FinishEnable(version uint64, outcome *EnableOutcome, now time.Time) (*BankAccount, error) {
	if err := outcome.Validate(); err != nil {
		return nil, err
	}
	if a.Version != version || a.EnablingUntil == nil {
		return nil, ErrStale
	}
	out := a.Clone()
	switch {
	case outcome.PaymentMethodID != "":
		ach := outcome.Ach
		out.State = BankAccountEnabled
		out.PaymentMethodID, out.ItemID, out.PlaidAccountID = outcome.PaymentMethodID, outcome.ItemID, outcome.PlaidAccountID
		out.Ach = &ach
		out.RefusedBy, out.Refusal = "", ""
	case outcome.RelinkRequired:
		// The account cannot be enabled with the outcome's token. A payment
		// method of an earlier enable is kept only if it was made from that
		// token: on the same connection, under the same Plaid account ID. One
		// made from another goes, being of a token that is dead or soon will
		// be. The agreement it was enabled under is kept.
		out.State = BankAccountRelinkRequired
		if out.ItemID != outcome.ItemID || out.PlaidAccountID != outcome.PlaidAccountID {
			out.PaymentMethodID, out.ItemID, out.PlaidAccountID = "", outcome.ItemID, outcome.PlaidAccountID
		}
		out.RefusedBy, out.Refusal = "", ""
	default:
		// The payment method of an earlier enable, and the connection and
		// Plaid account ID it was made with, are kept; those of an account
		// that had to be linked again with no payment method are not, being
		// of nothing.
		out.State = BankAccountRefused
		out.RefusedBy, out.Refusal = outcome.RefusedBy, outcome.Refusal
		if out.PaymentMethodID == "" {
			out.ItemID, out.PlaidAccountID = "", ""
		}
	}
	out.EnablingUntil = nil
	out.UpdatedAt = now
	out.Version++
	return out, nil
}

// ReleaseLease returns a with its lease let go, as of now, and nothing else
// changed. It is ErrStale as FinishEnable is.
func (a *BankAccount) ReleaseLease(version uint64, now time.Time) (*BankAccount, error) {
	if a.Version != version || a.EnablingUntil == nil {
		return nil, ErrStale
	}
	out := a.Clone()
	out.EnablingUntil = nil
	out.UpdatedAt = now
	out.Version++
	return out, nil
}

// Update returns a, the account as stored, with update made to it as of now,
// and whether there is anything to write (see Store.UpdateBankAccount).
//
// update is the account as the caller read it, at its Version and with its
// Nudges, with changes made to its State, PaymentMethodID, ItemID,
// PlaidAccountID, Ach, RefusedBy and Refusal, and its due time. ErrStale is
// returned when its Version is not a's. Nothing else of it may change: its
// keys and CreatedAt are fixed, the lease and EnableAttempt are the lease
// methods', and only FinishEnable refuses an account, so update cannot make
// one refused, or change its refusal. Its ItemID and PlaidAccountID change
// only with its PaymentMethodID, being that payment method's: so update makes
// an account BankAccountRelinkRequired only with the token of a payment
// method it has or is given, and one an enable found must be linked again,
// with no payment method, keeps its connection and Plaid account ID until it
// is given one. An account moved to BankAccountNotEnabled drops its payment
// method, which one not enabled never keeps (see "Linking the bank again" in
// the package comment for when the move is wrong, which the account alone
// cannot tell). Its UpdatedAt is the store's, and is not looked at; its
// Nudges are the store's too, and must be those it was read with, which tell
// whether it was nudged since.
//
// The due time is update's, unless the account was nudged after update was
// read, which a's Nudges tell: it is then the earlier of update's and a's, and
// a's if update has none, so the nudge is kept.
//
// A change to anything but the due time moves Version and UpdatedAt. The due
// time moving alone does not, and is still written.
func (a *BankAccount) Update(update *BankAccount, now time.Time) (*BankAccount, bool, error) {
	if err := update.Validate(); err != nil {
		return nil, false, err
	}
	if update.Version != a.Version {
		return nil, false, ErrStale
	}
	switch {
	case !sameUser(update.UserID, a.UserID), update.ID != a.ID, update.LinkID != a.LinkID, !update.CreatedAt.Equal(a.CreatedAt):
		return nil, false, fmt.Errorf("%w: a bank account's keys and creation time are fixed", ErrInvalidRecord)
	case update.EnableAttempt != a.EnableAttempt, !sameTime(update.EnablingUntil, a.EnablingUntil):
		return nil, false, fmt.Errorf("%w: the enabling lease is not updated", ErrInvalidRecord)
	case update.State == BankAccountRefused && (a.State != BankAccountRefused || update.RefusedBy != a.RefusedBy || update.Refusal != a.Refusal):
		return nil, false, fmt.Errorf("%w: only an enable refuses a bank account", ErrInvalidRecord)
	case update.PaymentMethodID == a.PaymentMethodID && (update.ItemID != a.ItemID || update.PlaidAccountID != a.PlaidAccountID):
		return nil, false, fmt.Errorf("%w: a plaid item id and account id change only with their payment method", ErrInvalidRecord)
	}

	out := a.Clone()
	out.State = update.State
	out.PaymentMethodID, out.ItemID, out.PlaidAccountID = update.PaymentMethodID, update.ItemID, update.PlaidAccountID
	out.RefusedBy, out.Refusal = update.RefusedBy, update.Refusal
	out.Ach = cloneAch(update.Ach)
	changed := out.State != a.State ||
		out.PaymentMethodID != a.PaymentMethodID ||
		out.ItemID != a.ItemID ||
		out.PlaidAccountID != a.PlaidAccountID ||
		out.RefusedBy != a.RefusedBy ||
		out.Refusal != a.Refusal ||
		!sameAch(out.Ach, a.Ach)

	out.DueAt = rescheduled(update.DueAt, update.Nudges, a.DueAt, a.Nudges)
	moved := !sameTime(out.DueAt, a.DueAt)
	if changed {
		out.UpdatedAt = now
		out.Version++
	}
	return out, changed || moved, nil
}

// Nudge returns a made due at at, unless it is due earlier already, with its
// nudges counted (see Store.NudgeBankAccount).
func (a *BankAccount) Nudge(at time.Time) *BankAccount {
	out := a.Clone()
	out.DueAt = NudgedDue(a.DueAt, at)
	out.Nudges++
	return out
}

// Claim returns a taken on by the worker: due again at until, which is after
// asOf. It is ErrNotDue for one not due at asOf.
func (a *BankAccount) Claim(asOf, until time.Time) (*BankAccount, error) {
	due, err := claimed(a.DueAt, asOf, until)
	if err != nil {
		return nil, err
	}
	out := a.Clone()
	out.DueAt = due
	return out, nil
}

// Clone returns a deep copy of a, or nil for a nil a.
func (a *BankAccount) Clone() *BankAccount {
	if a == nil {
		return nil
	}
	c := *a
	c.UserID = proto.Clone(a.UserID).(*commonpb.UserId)
	c.Ach = cloneAch(a.Ach)
	c.EnablingUntil = cloneTime(a.EnablingUntil)
	c.DueAt = cloneTime(a.DueAt)
	return &c
}

// PayoutStatus is where a payout stands. The values are stored as they are.
// They are Payout.Status's, and move only as it says (see CanMoveTo).
type PayoutStatus string

const (
	PayoutAwaitingDeposit PayoutStatus = "awaiting_deposit"
	PayoutPaying          PayoutStatus = "paying"
	PayoutPaid            PayoutStatus = "paid"
	PayoutReturning       PayoutStatus = "returning"
	PayoutReturned        PayoutStatus = "returned"
	PayoutCanceled        PayoutStatus = "canceled"
)

// payoutMoves are the statuses each status can move to: the moves of
// Payout.Status, and any run of them, since a payout may learn more than one
// at once.
var payoutMoves = map[PayoutStatus][]PayoutStatus{
	PayoutAwaitingDeposit: {PayoutPaying, PayoutPaid, PayoutReturning, PayoutReturned, PayoutCanceled},
	PayoutPaying:          {PayoutPaid, PayoutReturning, PayoutReturned},
	PayoutPaid:            {PayoutReturning, PayoutReturned},
	PayoutReturning:       {PayoutReturned},
	PayoutReturned:        nil,
	PayoutCanceled:        nil,
}

func (s PayoutStatus) valid() bool {
	_, ok := payoutMoves[s]
	return ok
}

// CanMoveTo reports whether a payout can go from s to to: forward along
// Payout.Status's moves, or nowhere. CANCELED and RETURNED are final.
func (s PayoutStatus) CanMoveTo(to PayoutStatus) bool {
	return s == to || slices.Contains(payoutMoves[s], to)
}

// UnderWay reports whether a payout in s is still being worked on: waiting
// for its deposit, being paid, or being returned. Such a payout is always due
// (see Payout.DueAt).
func (s PayoutStatus) UnderWay() bool {
	return s == PayoutAwaitingDeposit || s == PayoutPaying || s == PayoutReturning
}

// ReturnReason is why a payout's bank account did not get its money. The
// values are stored as they are. They are Payout.ReturnReason's.
type ReturnReason string

const (
	ReturnReasonNone     ReturnReason = ""
	ReturnReasonNotPaid  ReturnReason = "not_paid"
	ReturnReasonSentBack ReturnReason = "sent_back"
)

// PayoutStep is where the worker is with a payout, finer than its status. The
// store keeps it as it is given, at most MaxStepLength bytes of UTF-8, and
// never looks at it: what it holds is the worker's.
type PayoutStep string

// PaidAccount is the bank account a payout pays, and its bank, as they were
// when the payout was started: a payout shows them after the bank is removed.
type PaidAccount struct {
	// ID and LinkID are the account's and its link's in bank linking. Either
	// may no longer exist.
	ID     bankplaid.AccountID
	LinkID bankplaid.LinkID

	// Name, Mask, Type and LinkedAt are the account's, and InstitutionID and
	// InstitutionName its bank's, all as bank linking held them.
	Name            string
	Mask            string
	Type            bankplaid.AccountType
	LinkedAt        time.Time
	InstitutionID   string
	InstitutionName string
}

// NewPaidAccount returns the account of link that a payout started now pays,
// as link holds it.
func NewPaidAccount(link *bankplaid.BankLink, account *bankplaid.BankAccount) PaidAccount {
	return PaidAccount{
		ID:              account.ID,
		LinkID:          link.ID,
		Name:            account.Name,
		Mask:            account.Mask,
		Type:            account.Type,
		LinkedAt:        account.LinkedAt,
		InstitutionID:   link.InstitutionID,
		InstitutionName: link.InstitutionName,
	}
}

func (a PaidAccount) validate() error {
	switch {
	case a.ID == bankplaid.AccountID{}:
		return fmt.Errorf("%w: no bank account id", ErrInvalidRecord)
	case a.LinkID == bankplaid.LinkID{}:
		return fmt.Errorf("%w: no bank link id", ErrInvalidRecord)
	case !utf8.ValidString(a.Name) || utf8.RuneCountInString(a.Name) > bankplaid.MaxAccountNameLength:
		return fmt.Errorf("%w: account name over %d characters", ErrInvalidRecord, bankplaid.MaxAccountNameLength)
	case !utf8.ValidString(a.Mask) || utf8.RuneCountInString(a.Mask) > bankplaid.MaxAccountMaskLength:
		return fmt.Errorf("%w: account mask over %d characters", ErrInvalidRecord, bankplaid.MaxAccountMaskLength)
	case a.Type != bankplaid.AccountTypeChecking && a.Type != bankplaid.AccountTypeSavings:
		return fmt.Errorf("%w: account type %q", ErrInvalidRecord, a.Type)
	case a.LinkedAt.IsZero():
		return fmt.Errorf("%w: zero account link time", ErrInvalidRecord)
	case !utf8.ValidString(a.InstitutionID) || a.InstitutionID == "" || utf8.RuneCountInString(a.InstitutionID) > bankplaid.MaxInstitutionIDLength:
		return fmt.Errorf("%w: institution id must be 1 to %d characters", ErrInvalidRecord, bankplaid.MaxInstitutionIDLength)
	case !utf8.ValidString(a.InstitutionName) || a.InstitutionName == "" || utf8.RuneCountInString(a.InstitutionName) > bankplaid.MaxInstitutionNameLength:
		return fmt.Errorf("%w: institution name must be 1 to %d characters", ErrInvalidRecord, bankplaid.MaxInstitutionNameLength)
	}
	return nil
}

// Payout is one payment of a user's own money to their bank account (see
// Payout in flipcash.offramp.coinbase.v1). Amounts are US dollars in whole
// cents.
type Payout struct {
	ID     PayoutID
	UserID *commonpb.UserId

	// SwapID is the payout's source. At most one payout ever has it, of any
	// user (see Store.CreatePayout).
	SwapID SwapID

	// Account is the bank account paid.
	Account PaidAccount

	// DepositAddress is the user's deposit address the swap sends the money
	// to, as it was when the payout was started.
	DepositAddress string

	// AmountCents is what is sent to Coinbase: the swap's amount, above 0.
	AmountCents uint64

	// RequesterIPAddress is the IP address the request that started the
	// payout came from, IPv4 or IPv6, as text, kept as it was given. Coinbase
	// requires the user's IP address on the payout's withdrawal, on the
	// transfer that executes it, and on the transfer back to the wallet, all
	// of which the worker makes later, and a request sent again must name the
	// same. So it is fixed for the payout's life, and kept once it ends.
	RequesterIPAddress string

	Status PayoutStatus
	// Step is the worker's (see PayoutStep).
	Step PayoutStep

	// The Coinbase transfers of the payout, each empty until it is known:
	//
	//   - the deposit of its money into the user's Coinbase account, which
	//     may be known while the payout awaits it, and is from PAYING on;
	//   - the withdrawal to the bank, of the latest attempt, from PAYING on,
	//     which a PAID payout, and one whose bank sent the money back, has;
	//   - the bank's return of the withdrawal, from RETURNING on, which a
	//     payout whose bank sent the money back has;
	//   - and the transfer that sends the money back to the user's wallet,
	//     of the latest attempt, from RETURNING on, which a RETURNED payout
	//     has.
	//
	// A CANCELED payout has none: money that reached Coinbase is never
	// canceled. Each is set once and then fixed, but for the withdrawal and
	// the wallet transfer, which a later attempt replaces (see
	// WithdrawalAttempt). None is ever cleared, and no two are the same.
	// Every one a payout records stays its own for good, of any user's (see
	// Store.GetPayoutByTransfer), the ones a later attempt replaced too.
	DepositTransferID    string
	WithdrawalTransferID string
	ReturnTransferID     string
	WalletTransferID     string

	// WithdrawalAttempt counts the withdrawals tried, from 1 for the first,
	// and WalletAttempt the transfers back to the wallet. Neither goes back,
	// so each attempt's requests to Coinbase are its own, and each is at
	// least 1 once its transfer is known. A withdrawal or wallet transfer is
	// replaced only by the update that moves its attempt on.
	WithdrawalAttempt uint64
	WalletAttempt     uint64

	// BankAmountCents is what the bank is paid, nil until known, and at most
	// AmountCents. It is set from PAID on: on a PAID payout, and on one whose
	// bank sent the money back (ReturnReasonSentBack). While the payout is
	// PAYING it may be set, to Coinbase's estimate. It is never set while the
	// payout awaits its deposit, on one CANCELED, or on one whose bank was
	// not paid (ReturnReasonNotPaid), even if an estimate was set before.
	BankAmountCents *uint64
	// ReturnedAmountCents is what came back to the user, at most
	// AmountCents, set exactly once the payout is RETURNED.
	ReturnedAmountCents *uint64
	// ReturnReason is set exactly from RETURNING on, and then fixed. A PAID
	// payout's bank was paid, so its return is ReturnReasonSentBack.
	ReturnReason ReturnReason

	// StartedAt is when the payout was started, and its ID's time to the
	// millisecond. UpdatedAt is when it last changed; its due time alone
	// moving is not a change.
	StartedAt time.Time
	UpdatedAt time.Time

	// DueAt is when the worker next has something to do with the payout, nil
	// for nothing: it is in the due queue exactly while it is set (see
	// Store.GetPayoutsDue). It is always set while the payout is under way
	// (see PayoutStatus.UnderWay), so none is left behind, and may be set on
	// one that is not, as on one PAID whose bank sends the money back.
	DueAt *time.Time
	// Nudges counts the nudges the payout has had (see Store.NudgePayout).
	// It is the store's, like Version: an update compares it with the stored
	// one, to keep a nudge made since the payout was read.
	Nudges uint64

	// Version counts the changes to the payout, from 1. Its due time moving
	// alone is not a change.
	Version uint64
}

// Validate reports whether p can be recorded. Every refusal wraps
// ErrInvalidRecord.
func (p *Payout) Validate() error {
	if err := ValidateUserID(p.UserID); err != nil {
		return err
	}
	if err := p.ID.validate(p.StartedAt); err != nil {
		return err
	}
	if err := p.Account.validate(); err != nil {
		return err
	}
	transfers := map[string]string{}
	for name, id := range map[string]string{
		"deposit transfer id":    p.DepositTransferID,
		"withdrawal transfer id": p.WithdrawalTransferID,
		"return transfer id":     p.ReturnTransferID,
		"wallet transfer id":     p.WalletTransferID,
	} {
		if id == "" {
			continue
		}
		if err := validateCoinbaseID(name, id); err != nil {
			return err
		}
		if other, ok := transfers[id]; ok {
			return fmt.Errorf("%w: %s is the %s", ErrInvalidRecord, name, other)
		}
		transfers[id] = name
	}
	if err := p.validateMoney(); err != nil {
		return err
	}
	returning := p.Status == PayoutReturning || p.Status == PayoutReturned
	switch {
	case p.SwapID == SwapID{}:
		return fmt.Errorf("%w: no swap id", ErrInvalidRecord)
	case !isSolanaAddress(p.DepositAddress):
		return fmt.Errorf("%w: deposit address is not a solana address", ErrInvalidRecord)
	case p.AmountCents == 0:
		return fmt.Errorf("%w: zero amount", ErrInvalidRecord)
	case !isIPAddress(p.RequesterIPAddress):
		return fmt.Errorf("%w: requester ip address is not an ip address", ErrInvalidRecord)
	case !p.Status.valid():
		return fmt.Errorf("%w: payout status %q", ErrInvalidRecord, p.Status)
	case len(p.Step) > MaxStepLength || !utf8.ValidString(string(p.Step)):
		return fmt.Errorf("%w: step over %d bytes of utf-8", ErrInvalidRecord, MaxStepLength)
	case p.ReturnReason != ReturnReasonNone && p.ReturnReason != ReturnReasonNotPaid && p.ReturnReason != ReturnReasonSentBack:
		return fmt.Errorf("%w: return reason %q", ErrInvalidRecord, p.ReturnReason)
	case returning != (p.ReturnReason != ReturnReasonNone):
		return fmt.Errorf("%w: a payout has a return reason exactly from returning on", ErrInvalidRecord)
	case p.DueAt == nil && p.Status.UnderWay():
		return fmt.Errorf("%w: payout %s is not due", ErrInvalidRecord, p.Status)
	case p.DueAt != nil && p.DueAt.IsZero():
		return fmt.Errorf("%w: zero due time", ErrInvalidRecord)
	}
	return nil
}

// validateMoney reports whether p's transfers and amounts are those its
// status and return reason allow (see the fields' comments).
func (p *Payout) validateMoney() error {
	var (
		before   = p.Status == PayoutAwaitingDeposit || p.Status == PayoutCanceled
		paid     = p.Status == PayoutPaid || p.ReturnReason == ReturnReasonSentBack
		notPaid  = p.Status == PayoutAwaitingDeposit || p.Status == PayoutCanceled || p.ReturnReason == ReturnReasonNotPaid
		returned = p.Status == PayoutReturned
		returns  = p.Status == PayoutReturning || returned
	)
	switch {
	case p.Status == PayoutCanceled && p.DepositTransferID != "":
		return fmt.Errorf("%w: a canceled payout's money never reached coinbase", ErrInvalidRecord)
	case !before && p.DepositTransferID == "":
		return fmt.Errorf("%w: payout %s has no deposit", ErrInvalidRecord, p.Status)
	case before && p.WithdrawalTransferID != "":
		return fmt.Errorf("%w: payout %s has a withdrawal", ErrInvalidRecord, p.Status)
	case paid && p.WithdrawalTransferID == "":
		return fmt.Errorf("%w: payout whose bank was paid has no withdrawal", ErrInvalidRecord)
	case !returns && (p.ReturnTransferID != "" || p.WalletTransferID != ""):
		return fmt.Errorf("%w: payout %s has a return or wallet transfer", ErrInvalidRecord, p.Status)
	case p.ReturnReason == ReturnReasonSentBack && p.ReturnTransferID == "":
		return fmt.Errorf("%w: payout whose bank sent the money back has no return", ErrInvalidRecord)
	case returned && p.WalletTransferID == "":
		return fmt.Errorf("%w: returned payout has no wallet transfer", ErrInvalidRecord)
	case p.WithdrawalTransferID != "" && p.WithdrawalAttempt == 0, p.WalletTransferID != "" && p.WalletAttempt == 0:
		return fmt.Errorf("%w: a transfer with no attempt", ErrInvalidRecord)
	case p.BankAmountCents != nil && notPaid:
		return fmt.Errorf("%w: bank amount on a payout whose bank is not paid", ErrInvalidRecord)
	case p.BankAmountCents == nil && paid:
		return fmt.Errorf("%w: payout whose bank was paid has no bank amount", ErrInvalidRecord)
	case (p.ReturnedAmountCents != nil) != returned:
		return fmt.Errorf("%w: a payout has a returned amount exactly once returned", ErrInvalidRecord)
	case p.BankAmountCents != nil && *p.BankAmountCents > p.AmountCents,
		p.ReturnedAmountCents != nil && *p.ReturnedAmountCents > p.AmountCents:
		return fmt.Errorf("%w: more than the payout's amount", ErrInvalidRecord)
	}
	return nil
}

// Created returns p as Store.CreatePayout records it: at Version 1, with
// UpdatedAt its StartedAt. p is a payout just started: AWAITING_DEPOSIT and
// due, with none of its transfers known, no withdrawal or wallet transfer
// tried, and no Version or Nudges of its own.
func (p *Payout) Created() (*Payout, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	switch {
	case p.Status != PayoutAwaitingDeposit:
		return nil, fmt.Errorf("%w: a new payout awaits its deposit", ErrInvalidRecord)
	case p.DepositTransferID != "" || p.WithdrawalTransferID != "" || p.ReturnTransferID != "" || p.WalletTransferID != "":
		return nil, fmt.Errorf("%w: a new payout has no transfers", ErrInvalidRecord)
	case p.WithdrawalAttempt != 0 || p.WalletAttempt != 0:
		return nil, fmt.Errorf("%w: a new payout has no attempts", ErrInvalidRecord)
	case p.Version != 0 || p.Nudges != 0:
		return nil, fmt.Errorf("%w: a new payout has no version or nudges", ErrInvalidRecord)
	}
	out := p.Clone()
	out.UpdatedAt = p.StartedAt
	out.Version = 1
	return out, nil
}

// Update returns p, the payout as stored, with update made to it as of now,
// and whether there is anything to write (see Store.UpdatePayout).
//
// update is the payout as the caller read it, at its Version and with its
// Nudges, with changes made to its status, step, transfers, attempts, amounts
// known since, return reason, and due time. ErrStale is returned when its
// Version is not p's. What the payout was started with is fixed: its ID,
// user, swap, account, deposit address, amount, requester IP address and
// start time. Its status moves only as CanMoveTo allows, its return reason is
// fixed once set, and a PAID payout's return is ReturnReasonSentBack. Its
// transfers are fixed once set, but for a withdrawal or wallet transfer that
// update replaces while moving its attempt on, and its attempts never go
// back. Its UpdatedAt is the store's, and is not looked at; its Nudges are
// the store's too, and must be those it was read with, which tell whether it
// was nudged since.
//
// The due time is update's, unless the payout was nudged after update was
// read, which p's Nudges tell: it is then the earlier of update's and p's, and
// p's if update has none, so the nudge is kept, even on a payout update takes
// out of the queue.
//
// A change to anything but the due time moves Version and UpdatedAt. The due
// time moving alone does not, and is still written.
func (p *Payout) Update(update *Payout, now time.Time) (*Payout, bool, error) {
	if err := update.Validate(); err != nil {
		return nil, false, err
	}
	if update.Version != p.Version {
		return nil, false, ErrStale
	}
	switch {
	case update.ID != p.ID,
		!sameUser(update.UserID, p.UserID),
		update.SwapID != p.SwapID,
		!samePaidAccount(update.Account, p.Account),
		update.DepositAddress != p.DepositAddress,
		update.AmountCents != p.AmountCents,
		update.RequesterIPAddress != p.RequesterIPAddress,
		!update.StartedAt.Equal(p.StartedAt):
		return nil, false, fmt.Errorf("%w: what a payout was started with is fixed", ErrInvalidRecord)
	case !p.Status.CanMoveTo(update.Status):
		return nil, false, fmt.Errorf("%w: payout cannot go from %s to %s", ErrInvalidRecord, p.Status, update.Status)
	case p.ReturnReason != ReturnReasonNone && update.ReturnReason != p.ReturnReason:
		return nil, false, fmt.Errorf("%w: a payout's return reason is fixed", ErrInvalidRecord)
	case p.Status == PayoutPaid && update.ReturnReason == ReturnReasonNotPaid:
		return nil, false, fmt.Errorf("%w: a paid payout's bank was paid", ErrInvalidRecord)
	case update.WithdrawalAttempt < p.WithdrawalAttempt, update.WalletAttempt < p.WalletAttempt:
		return nil, false, fmt.Errorf("%w: an attempt goes back", ErrInvalidRecord)
	case setAgain(p.DepositTransferID, update.DepositTransferID), setAgain(p.ReturnTransferID, update.ReturnTransferID):
		return nil, false, fmt.Errorf("%w: a deposit or return transfer is fixed once set", ErrInvalidRecord)
	case !replacedByAttempt(p.WithdrawalTransferID, p.WithdrawalAttempt, update.WithdrawalTransferID, update.WithdrawalAttempt):
		return nil, false, fmt.Errorf("%w: a withdrawal is replaced only by a new attempt", ErrInvalidRecord)
	case !replacedByAttempt(p.WalletTransferID, p.WalletAttempt, update.WalletTransferID, update.WalletAttempt):
		return nil, false, fmt.Errorf("%w: a wallet transfer is replaced only by a new attempt", ErrInvalidRecord)
	}

	out := p.Clone()
	out.Status = update.Status
	out.Step = update.Step
	out.DepositTransferID = update.DepositTransferID
	out.WithdrawalTransferID = update.WithdrawalTransferID
	out.ReturnTransferID = update.ReturnTransferID
	out.WalletTransferID = update.WalletTransferID
	out.WithdrawalAttempt = update.WithdrawalAttempt
	out.WalletAttempt = update.WalletAttempt
	out.BankAmountCents = cloneCents(update.BankAmountCents)
	out.ReturnedAmountCents = cloneCents(update.ReturnedAmountCents)
	out.ReturnReason = update.ReturnReason
	changed := out.Status != p.Status ||
		out.Step != p.Step ||
		out.DepositTransferID != p.DepositTransferID ||
		out.WithdrawalTransferID != p.WithdrawalTransferID ||
		out.ReturnTransferID != p.ReturnTransferID ||
		out.WalletTransferID != p.WalletTransferID ||
		out.WithdrawalAttempt != p.WithdrawalAttempt ||
		out.WalletAttempt != p.WalletAttempt ||
		!sameCents(out.BankAmountCents, p.BankAmountCents) ||
		!sameCents(out.ReturnedAmountCents, p.ReturnedAmountCents) ||
		out.ReturnReason != p.ReturnReason

	out.DueAt = rescheduled(update.DueAt, update.Nudges, p.DueAt, p.Nudges)
	moved := !sameTime(out.DueAt, p.DueAt)
	if changed {
		out.UpdatedAt = now
		out.Version++
	}
	return out, changed || moved, nil
}

// NewTransferIDs returns the transfer IDs p records that before, the payout as
// it was, did not record in the same place: those an update from before to p
// gives the payout, which a store records as its own (see
// Store.UpdatePayout).
func (p *Payout) NewTransferIDs(before *Payout) []string {
	var ids []string
	for _, pair := range [][2]string{
		{p.DepositTransferID, before.DepositTransferID},
		{p.WithdrawalTransferID, before.WithdrawalTransferID},
		{p.ReturnTransferID, before.ReturnTransferID},
		{p.WalletTransferID, before.WalletTransferID},
	} {
		if pair[0] != "" && pair[0] != pair[1] {
			ids = append(ids, pair[0])
		}
	}
	return ids
}

// Nudge returns p made due at at, unless it is due earlier already, with its
// nudges counted (see Store.NudgePayout).
func (p *Payout) Nudge(at time.Time) *Payout {
	out := p.Clone()
	out.DueAt = NudgedDue(p.DueAt, at)
	out.Nudges++
	return out
}

// Claim returns p taken on by the worker: due again at until, which is after
// asOf. It is ErrNotDue for one not due at asOf.
func (p *Payout) Claim(asOf, until time.Time) (*Payout, error) {
	due, err := claimed(p.DueAt, asOf, until)
	if err != nil {
		return nil, err
	}
	out := p.Clone()
	out.DueAt = due
	return out, nil
}

// Clone returns a deep copy of p, or nil for a nil p.
func (p *Payout) Clone() *Payout {
	if p == nil {
		return nil
	}
	c := *p
	c.UserID = proto.Clone(p.UserID).(*commonpb.UserId)
	c.BankAmountCents = cloneCents(p.BankAmountCents)
	c.ReturnedAmountCents = cloneCents(p.ReturnedAmountCents)
	c.DueAt = cloneTime(p.DueAt)
	return &c
}

// Sweep is where the sweep of Coinbase's transfers stands: the listing of
// every transfer updated since the last sweep (ListTransfersUpdatedSince),
// which finds what no webhook told of. One server sweeps at a time, holding a
// lease.
type Sweep struct {
	// LastStartedAt is when the last sweep that finished was started, nil
	// until one has finished. The next lists the transfers updated since
	// before it.
	LastStartedAt *time.Time

	// HeldUntil is when the lease of the sweep under way ends, nil when none
	// is under way.
	HeldUntil *time.Time

	// Version counts the changes to the sweep, from 1 for the first lease
	// taken; 0 before any.
	Version uint64
}

// Take returns s with its lease taken until until, as of now. It is
// ErrSweepHeld while another lease has not ended by now.
func (s *Sweep) Take(now, until time.Time) (*Sweep, error) {
	switch {
	case !until.After(now):
		return nil, fmt.Errorf("%w: lease ends before it starts", ErrInvalidRecord)
	case s.HeldUntil != nil && s.HeldUntil.After(now):
		return nil, ErrSweepHeld
	}
	out := s.Clone()
	out.HeldUntil = &until
	out.Version++
	return out, nil
}

// Finish returns s with a sweep started at startedAt recorded as finished,
// and its lease let go. version is the sweep's as the lease was taken:
// ErrStale is returned when that is not s's, or s holds no lease. A sweep
// started before the last one finished is refused.
func (s *Sweep) Finish(version uint64, startedAt time.Time) (*Sweep, error) {
	switch {
	case startedAt.IsZero():
		return nil, fmt.Errorf("%w: zero sweep start time", ErrInvalidRecord)
	case s.Version != version || s.HeldUntil == nil:
		return nil, ErrStale
	case s.LastStartedAt != nil && startedAt.Before(*s.LastStartedAt):
		return nil, fmt.Errorf("%w: sweep started before the last one", ErrInvalidRecord)
	}
	out := s.Clone()
	out.LastStartedAt = &startedAt
	out.HeldUntil = nil
	out.Version++
	return out, nil
}

// Clone returns a deep copy of s, or nil for a nil s.
func (s *Sweep) Clone() *Sweep {
	if s == nil {
		return nil
	}
	c := *s
	c.LastStartedAt = cloneTime(s.LastStartedAt)
	c.HeldUntil = cloneTime(s.HeldUntil)
	return &c
}

// NudgedDue returns when a record due at due, nil for one not due, is due
// once it is nudged to be due at at: at, unless it is due earlier already.
func NudgedDue(due *time.Time, at time.Time) *time.Time {
	if due != nil && !due.After(at) {
		return cloneTime(due)
	}
	return &at
}

// ValidateUserID reports whether userID can be recorded: model.UserIDSize
// bytes. A refusal wraps ErrInvalidRecord.
func ValidateUserID(userID *commonpb.UserId) error {
	if len(userID.GetValue()) != model.UserIDSize {
		return fmt.Errorf("%w: user id must be %d bytes, got %d", ErrInvalidRecord, model.UserIDSize, len(userID.GetValue()))
	}
	return nil
}

// ValidateAccountKey reports whether the user's account can be recorded. A
// refusal wraps ErrInvalidRecord.
func ValidateAccountKey(userID *commonpb.UserId, id bankplaid.AccountID) error {
	if err := ValidateUserID(userID); err != nil {
		return err
	}
	if id == (bankplaid.AccountID{}) {
		return fmt.Errorf("%w: no bank account id", ErrInvalidRecord)
	}
	return nil
}

// ValidateClaim reports whether a due record can be taken on as of asOf until
// until. A refusal wraps ErrInvalidRecord.
func ValidateClaim(asOf, until time.Time) error {
	if !until.After(asOf) {
		return fmt.Errorf("%w: claim ends before it starts", ErrInvalidRecord)
	}
	return nil
}

// claimed returns the due time of a record due at due that is taken on as of
// asOf until until, or ErrNotDue.
func claimed(due *time.Time, asOf, until time.Time) (*time.Time, error) {
	if err := ValidateClaim(asOf, until); err != nil {
		return nil, err
	}
	if due == nil || due.After(asOf) {
		return nil, ErrNotDue
	}
	return &until, nil
}

// rescheduled returns a record's due time once it is written as wanted by a
// caller who read it with readNudges, over the stored due time and nudges:
// wanted, unless a nudge came after the read, when the stored time is kept if
// it is earlier, or wanted is none.
func rescheduled(wanted *time.Time, readNudges uint64, stored *time.Time, storedNudges uint64) *time.Time {
	if readNudges == storedNudges || stored == nil {
		return cloneTime(wanted)
	}
	if wanted == nil || stored.Before(*wanted) {
		return cloneTime(stored)
	}
	return cloneTime(wanted)
}

func validateCoinbaseID(name, id string) error {
	if id == "" || len(id) > MaxCoinbaseIDLength || !coinbaseIDPattern.MatchString(id) {
		return fmt.Errorf("%w: %s is not a coinbase id", ErrInvalidRecord, name)
	}
	return nil
}

func validateRefusal(by RefusedBy, code string) error {
	switch {
	case by != RefusedByPlaid && by != RefusedByCoinbase:
		return fmt.Errorf("%w: refused by %q", ErrInvalidRecord, by)
	case len(code) > MaxRefusalLength || !refusalPattern.MatchString(code):
		return fmt.Errorf("%w: refusal is not a code of at most %d bytes", ErrInvalidRecord, MaxRefusalLength)
	}
	return nil
}

// validateConnection reports whether itemID and plaidAccountID can be kept as
// a Plaid Item ID and the ID of an account on it. Bank linking takes any that
// is not empty; each is bounded here, and must be UTF-8, to be stored.
func validateConnection(itemID, plaidAccountID string) error {
	if itemID == "" || len(itemID) > MaxItemIDLength || !utf8.ValidString(itemID) {
		return fmt.Errorf("%w: plaid item id is empty or over %d bytes of utf-8", ErrInvalidRecord, MaxItemIDLength)
	}
	if plaidAccountID == "" || len(plaidAccountID) > MaxPlaidAccountIDLength || !utf8.ValidString(plaidAccountID) {
		return fmt.Errorf("%w: plaid account id is empty or over %d bytes of utf-8", ErrInvalidRecord, MaxPlaidAccountIDLength)
	}
	return nil
}

// validUserAgent reports whether userAgent can be kept with an ACH agreement
// (see AchAgreement.UserAgent): not blank, UTF-8, and at most
// MaxUserAgentLength bytes. One that is not is refused, never trimmed or cut
// short to fit.
func validUserAgent(userAgent string) bool {
	return strings.TrimSpace(userAgent) != "" && len(userAgent) <= MaxUserAgentLength && utf8.ValidString(userAgent)
}

// isIPAddress reports whether address is an IP address the payments client
// sends Coinbase: one netip parses, IPv4 or IPv6, with no zone. It is checked
// as that client checks it, and kept as it is, not normalized.
func isIPAddress(address string) bool {
	ip, err := netip.ParseAddr(address)
	return err == nil && ip.Zone() == ""
}

// isSolanaAddress reports whether address is the base58 of 32 bytes.
func isSolanaAddress(address string) bool {
	decoded, err := base58.Decode(address)
	return err == nil && len(decoded) == ed25519.PublicKeySize
}

// setAgain reports whether a transfer set once, as was, is set to another,
// or cleared, as now.
func setAgain(was, now string) bool { return was != "" && now != was }

// replacedByAttempt reports whether a transfer of an attempt, was at
// wasAttempt, may become now at nowAttempt: set the first time, kept, or
// replaced by a later attempt, but never cleared.
func replacedByAttempt(was string, wasAttempt uint64, now string, nowAttempt uint64) bool {
	return was == "" || now == was || (now != "" && nowAttempt > wasAttempt)
}

func sameUser(a, b *commonpb.UserId) bool { return bytes.Equal(a.GetValue(), b.GetValue()) }

func samePaidAccount(a, b PaidAccount) bool {
	return a.ID == b.ID && a.LinkID == b.LinkID &&
		a.Name == b.Name && a.Mask == b.Mask && a.Type == b.Type && a.LinkedAt.Equal(b.LinkedAt) &&
		a.InstitutionID == b.InstitutionID && a.InstitutionName == b.InstitutionName
}

func sameAch(a, b *AchVersion) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.VersionID == b.VersionID && a.AgreedAt.Equal(b.AgreedAt)
}

func sameCents(a, b *uint64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// sameTime reports whether a and b are both none, or the same instant.
func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func cloneAch(a *AchVersion) *AchVersion {
	if a == nil {
		return nil
	}
	c := *a
	return &c
}

func cloneCents(c *uint64) *uint64 {
	if c == nil {
		return nil
	}
	v := *c
	return &v
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	c := *t
	return &c
}
