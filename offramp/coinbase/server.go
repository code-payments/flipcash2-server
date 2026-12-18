// Package coinbase pays a user's own money out to their bank account in the
// United States through Coinbase. It serves the flipcash.offramp.coinbase.v1
// Offramp service, whose comments say what a client is promised, and keeps
// what payouts need in a Store, whose comment says what is kept and how it
// changes.
//
// So far the server answers GetPayoutOptions, AuthorizeAch, EnableBankAccount,
// GetPayoutStatus and ListPayouts: it reads what is recorded, records a user's
// agreement to the ACH authorization, and registers a user's bank accounts
// with Coinbase. StartPayout answers UNIMPLEMENTED (see "Not built").
//
// # Who may use it
//
// GetPayoutOptions, AuthorizeAch and EnableBankAccount are behind a staff gate
// for now (staffOnly), and answer DENIED to a caller who is not staff. It is
// transitional while the feature is built, as bank linking's is, and is removed
// by deleting its checks. EnableBankAccount also answers DENIED to a caller
// Coinbase has blocked (see "Enabling a bank account"). GetPayoutOptions and
// AuthorizeAch answer DENIED for nothing else: neither reads the caller's
// verification or asks Coinbase where the caller stands, since
// GetPayoutOptions does not say whether the caller is verified (GetKycState
// does), and AuthorizeAch only records what the user agreed to.
// GetPayoutOptions asks Coinbase only whether a deposit address not active yet
// is now (see "Payout options"). GetPayoutStatus and ListPayouts check
// nothing, and never answer DENIED: a user can always follow the payouts they
// started.
//
// # Payout options
//
// GetPayoutOptions reads, at the same time, what is recorded of the caller here
// (Store.GetUserAndBankAccounts) and their links as Flipcash holds them
// (bankplaid.Links.GetLinks), with no call to Plaid however old a link is. It
// lists every account of every link, in the order ListBankLinks lists them,
// with a status worked out from the account's record here, if there is one,
// and the account and the link it is on as Flipcash holds them
// (accountState). An account's processor token is of the Plaid connection
// (Item) its link runs on now and Plaid's ID of the account there, so a record
// made with both (BankAccount.ItemID is the link's ItemID, and
// BankAccount.PlaidAccountID the account's PlaidAccountID) is of the
// account's current token:
//
//   - no record, or one not enabled: NOT_ENABLED;
//   - enabled, with a payment method of the current token: ENABLED;
//   - enabled, needing repair or to be linked again, of another token:
//     NOT_ENABLED. The user linked the bank again since, which carried the
//     link over to a new connection, or Plaid gave the account another ID on
//     the same connection, as it may at a bank with tokenized account
//     numbers, while bank linking kept the account's ID
//     (bankplaid.ReconcileAccounts). The payment method was made with the old
//     token, which stops working, or the old token is the one the account
//     could not be enabled with;
//   - needing repair, of the current token: NEEDS_REPAIR;
//   - to be linked again, of the current token: RELINK_REQUIRED (see
//     "Linking the bank again");
//   - refused: REFUSED, whatever the token, since what was refused is the
//     account itself.
//
// A record of an account that no link holds any more is not listed: the
// account upkeep, not built yet, deletes it. The ACH authorization and the
// limits are the server's Config.
//
// The deposit address is the user's (see "The user's Coinbase account"), and
// is shown only once it is active, the one status in which money sent to it
// is sure to be credited: it is unset while none is recorded, and while the
// one recorded is not active yet, even when an account is ENABLED. While it
// is recorded not active, the options read that one address again from
// Coinbase by its ID (payments.Client.GetDepositAddress), within
// depositAddressReadTimeout (2 seconds), after the reads above, since it
// needs the user's record. Once Coinbase says it is active it is recorded so
// (Store.MarkDepositAddressActive) and shown, and from then on Coinbase is not
// asked again. The read needs no IP address, and nothing is made here.
//
// Nothing that goes wrong with the address fails the options: it is left
// unset, as it is while Coinbase holds it pending, and the app gets the
// options again later. A read that fails or runs out of time, or a failure to
// record the address active, is logged as a warning, Coinbase's errors by
// their status, type and correlation ID alone; so is an address Coinbase
// holds inactive, which it never made ready. Nothing replaces such an address
// for now (see "Not built"), so the user can make no payout until one does.
//
// EnableBankAccount answers OK with the options made the same way, so its
// answer too reads again a deposit address recorded not active.
//
// # The ACH authorization
//
// The server holds one version of the text (Config.AchAuthorization). Its
// VersionID is both what the app is shown and sends back in AuthorizeAch, and
// what enabling a bank account sends Coinbase as the version of the
// agreement. A new text comes with a new version ID, and the two are changed
// together, in the parent's configuration: no text is in this repository.
//
// AuthorizeAch answers OUTDATED, and records nothing, for a version that is
// not the server's, compared exactly. Otherwise it records the agreement
// (Store.RecordAchAgreement) as of the server's clock, with what Coinbase
// requires of the request the user agreed in, kept as Store says:
//
//   - its IP address, resolved by the IPResolver the parent passes and vetted
//     with kyccoinbase.ValidRequesterIP, as the Kyc service does (see
//     "Requester IP" in package kyc/coinbase). A resolver that fails, or an
//     address refused, is a deployment fault: the RPC fails with Internal,
//     logged without the address, and nothing is recorded. The address is
//     kept as Coinbase is to be sent it: an IPv4 address mapped into IPv6 as
//     the IPv4 address;
//   - its user agent: the request's user-agent metadata, which the app sets
//     on every request to Flipcash, kept exactly as it came, with what the
//     app's gRPC library adds to it. A request with none, with more than one,
//     or with one the store cannot keep (blank, over MaxUserAgentLength
//     bytes, or not UTF-8) is InvalidArgument, logged as a warning that says
//     which and not the value, and nothing is recorded: a user agent made up,
//     trimmed or cut short here would not be the request's.
//
// Neither is ever logged. An agreement is answered OK whether or not it
// replaced the one recorded: one at or before the latest, by the server's
// clock, changes nothing (see Store.RecordAchAgreement).
//
// While a new version is rolled out, servers may hold different ones for a
// moment, so an app may be told OUTDATED by one server for the version another
// showed it. It gets the options again, as after any OUTDATED.
//
// # Enabling a bank account
//
// EnableBankAccount registers one of the caller's linked accounts with
// Coinbase as a payment method, which is what a payout pays. It answers in the
// order EnableBankAccountResponse fixes, and asks Plaid and Coinbase about the
// account only once each answer that needs neither is ruled out:
//
//  1. DENIED for a caller who is not staff.
//  2. The caller's status with Coinbase for PRODUCT_OFFRAMP, read from
//     Coinbase each time (kyccoinbase.StatusReader), as linking a bank reads
//     it (package bank/plaid): DENIED when BLOCKED, KYC_REQUIRED when anything
//     but VERIFIED. A status that cannot be read fails the RPC.
//  3. NOT_FOUND for an account the caller has not linked, as Flipcash holds
//     their links (bankplaid.Links.GetAccount), with no call to Plaid.
//  4. The account's status, worked out as GetPayoutOptions works it out
//     (accountState): OK, with the caller's options, for one ENABLED,
//     BANK_LINK_NEEDS_ACTION for one NEEDS_REPAIR, and RELINK_REQUIRED for one
//     RELINK_REQUIRED, with nothing asked of Plaid or Coinbase and nothing
//     written. One NOT_ENABLED or REFUSED goes on: an account refused may be
//     tried again.
//  5. AUTHORIZATION_REQUIRED unless the caller's latest ACH agreement
//     (User.Ach) is of the version the server holds, compared exactly.
//
// The rest is done under the account's enabling lease (Store.TakeEnableLease),
// so that one enable of an account at a time asks Plaid and Coinbase about it,
// as making a processor token requires. An enable that finds the lease held
// fails with Aborted, logged as information: another enable of the account is
// under way, and the client retries after a gRPC error, as it does after any,
// by when the account is usually settled. Once taken, the account's status is
// worked out again from the record the take returned, so an enable that read
// the account before another settled it answers as step 4 does, and goes no
// further.
//
// The lease lasts enableLease (3 minutes), more than the work under it can
// take: that is bounded by enableTimeout (2 minutes), each call within its
// client's own timeout, and recording its outcome or letting go of the lease
// by finishTimeout (15 seconds). From the lease on, the enable goes on whether
// or not the client waits for it, so that what Coinbase makes is recorded. A
// lease whose holder died runs out by itself: until then the account answers
// Aborted. So does an account whose take landed but whose answer was lost (see
// Store.TakeEnableLease).
//
// Under the lease:
//
//  1. The user's account at Coinbase and its deposit address, each made once
//     per user (see "The user's Coinbase account"): KYC_REQUIRED when Coinbase
//     does not hold the user verified for either. An account Coinbase is not
//     ready to make the address for fails the RPC with Unavailable.
//  2. A processor token for the account, from Plaid's coinbase processor
//     (bankplaid.Links.CreateProcessorToken), on the connection its link runs
//     on now, for the ID Plaid gives the account there now (the token's
//     ItemID and PlaidAccountID): NOT_FOUND when Plaid reports the account or
//     its link gone, which bank linking removes first; BANK_LINK_NEEDS_ACTION
//     when Plaid reports a problem with the link or its bank, which bank
//     linking records on the link, the account's status unchanged; and
//     ACCOUNT_REFUSED when Plaid will not let Coinbase reach the account,
//     recorded as refused by Plaid with the code refusalNoProcessorToken. Any
//     other failure fails the RPC.
//  3. A payment method (payments.Client.CreatePaymentMethod) for the
//     customer, from the token, with the ACH authorization the user's latest
//     agreement records: its version, when they agreed, and the IP address and
//     user agent of the request they agreed in, as kept, never anything of
//     this request.
//
// What Coinbase answers the payment method with:
//
//   - the payment method: recorded as the account's (Store.FinishEnable),
//     with the Item the token was made on and the account's Plaid ID there,
//     and the version of the agreement, and answered OK with the caller's
//     options (see "Payout options"), which
//     show the account ENABLED, and the deposit address once it is active. A
//     payment method Coinbase makes is expected to be active.
//     Should one not be, it is recorded and answered all the same, as the
//     account's, so that it is not left an orphan; the account is made due at
//     once (Store.NudgeBankAccount, best effort) for the account upkeep, which
//     deals with a payment method Coinbase cannot use as with any other; and
//     it is logged as a warning;
//   - account_verification_failed or unsupported_account: the account is
//     recorded as refused by Coinbase, with the error type as the code, and
//     answered ACCOUNT_REFUSED;
//   - processor_token_rejected: the token did not reach the account, which
//     Plaid may know the reason for. The token's link is read from Plaid
//     again (bankplaid.Links.ReadLink), which records on the link what Plaid
//     says. NOT_FOUND when the link or the account is gone, which the read
//     removes; BANK_LINK_NEEDS_ACTION when Plaid reports a problem with the
//     link or its bank (bankplaid.BankLink.HasProblem), the account's status
//     unchanged. When the link has moved on from the token, to another Item,
//     or Plaid has given the account another ID, as when the user linked the
//     bank again during the enable, the RPC fails with Aborted, logged as
//     information, with nothing recorded: the client retries, as after any
//     gRPC error, and the retry asks with a token of the link as it now
//     stands. Only when the link is fine and still the token's is the
//     account recorded as refused by Coinbase, with the error type as the
//     code, and answered ACCOUNT_REFUSED. A read Plaid gives no answer to, or
//     one that fails, fails the RPC, with nothing recorded;
//   - already_exists: the token made a payment method that was never
//     recorded (see "Orphan payment methods"), so the account cannot be
//     enabled with the token. It is recorded as to be linked again, with the
//     token's Item and Plaid account ID (see "Linking the bank again"),
//     logged as a warning, and answered RELINK_REQUIRED;
//   - customer_not_authorized: KYC_REQUIRED, with nothing recorded. Coinbase no
//     longer holds the user verified, whatever their status said a moment
//     before;
//   - idempotency_error: Coinbase holds the key for another request, which
//     the key is made never to be (see "Idempotency keys"). The RPC fails,
//     with nothing recorded, logged as a warning of its own that says so;
//   - link_provider_not_enabled_for_entity or invalid_request: a fault of the
//     deployment or of this server. The RPC fails, with nothing recorded;
//   - any other failure: the RPC fails, with nothing recorded. One that may
//     pass (cdp.IsRetryable) is first tried again, with the same key and
//     token, which Coinbase answers as one request, up to
//     maxPaymentMethodTries (3) in all, 250 and then 500 milliseconds apart.
//
// Every answer that records nothing lets go of the lease
// (Store.ReleaseEnableLease); one that records something lets go of it in the
// same write. Either is tried again when the account changed under the lease
// (ErrStale), as Store.FinishEnable says: the account is read again, and the
// lease ended at its version while it is still the enable's, or taken as
// ended when an earlier try that seemed to fail did end it. When recording an
// outcome fails for good, the RPC fails, and the lease runs out by itself;
// when letting go of the lease does, it is logged, and the answer stands.
//
// # The user's Coinbase account
//
// A user's account at Coinbase, which their payouts pass through, and its
// deposit address are made by the first enable that finds them not recorded,
// once per user, whichever of their bank accounts it enables. Both are made
// with the IP address of that enable's request, resolved and vetted as
// AuthorizeAch's (see "The ACH authorization"), before the lease is taken, and
// only when one of them is missing. Neither address is kept (see Store).
//
// The account is the customer's at Coinbase with the user's account name
// (accountName): "offramp-" and their user ID in hex, which is theirs alone,
// since Coinbase allows a name to only one of Flipcash's accounts. It names
// the user to Coinbase, which knows who its customer is already, and lets
// support find the account from the user ID. An enable first lists the
// customer's accounts (payments.Client.ListAccounts) and takes the one with
// that name, made by an earlier enable that did not record it, and otherwise
// creates it under a new random key. The name, not the key, keeps the user to
// one account: of the enables of every account the user shared, which the app
// makes at once after a bank is linked, each may try to create it, and all but
// the first are refused the name (already_exists) and list the accounts again,
// as is an enable whose earlier try made the account but lost the answer. It
// is then recorded (Store.SetCoinbaseAccount), and never changes. Coinbase
// answers KYC_REQUIRED's customer_not_authorized here too, with nothing
// recorded.
//
// The key is new each time because Coinbase remembers a refusal under its key
// for as long as it keeps the key, 24 hours: under a key kept for the user,
// an account refused customer_not_authorized, as when Coinbase stops holding
// the user verified just after their status was read, would be refused again
// until then, even once they are verified again. A new key also judges each
// create on its own request, where Coinbase takes a key sent again only with
// the same request, the IP address included.
//
// The deposit address is recorded (Store.SetDepositAddress) as soon as
// Coinbase makes it, active or not, by the first enable that finds none
// recorded, and never changes. That enable lists the account's deposit
// addresses (payments.Client.ListDepositAddresses), which an earlier enable
// whose answer was lost, or one under way, may have made, and takes the oldest
// active one, or else the oldest pending one (usableAddress). An inactive
// address, which may never be ready, is never taken. An account with none it
// may take gets one (payments.Client.CreateDepositAddress) under the key of
// the minute (see "Idempotency keys"): the enables of the user's accounts at
// once, as the app makes them after a bank is linked, share the key and make
// one address. One of them sent from another IP address is refused the key
// (idempotency_error), and takes the address listed then, or, with none
// listed yet, fails the RPC as an account not ready does, below. Two enables
// either side of a minute's end may make two addresses: the one recorded
// first stands, the other enable takes it (ErrAlreadySet), and the other
// address is never used.
//
// An address is recorded whatever its status, so that an ENABLED account
// always has one recorded, and the enable goes on with one not active yet,
// since a payment method does not need it: the address is shown, and payouts
// can be made to it, only once it is active (see "Payout options"). Under the
// lease an enable does not read again an address recorded not active: the
// options it answers with do, as GetPayoutOptions' do, and the lease is better
// let go of at once.
//
// An account Coinbase is not ready to make an address for yet
// (account_not_ready), as a brand-new one may be, fails the RPC with
// Unavailable, logged as information, with nothing recorded of the bank
// account and its lease let go of; the Coinbase account stays recorded. The
// client tries again, as after any gRPC error, and once a minute has passed
// asks under a new key, which Coinbase judges afresh. An address refused
// customer_not_authorized, as when Coinbase stops holding the user verified
// after their account was made, is answered KYC_REQUIRED, as the account
// would be, logged as information, with nothing recorded of the bank account
// and its lease let go of; the Coinbase account stays recorded. Coinbase
// remembers the refusal under the minute's key, so an enable within the
// minute is refused again, and one after it is judged afresh. Any other
// failure of the address fails the RPC.
//
// # Idempotency keys
//
// Every key sent Coinbase but the account's, which is random (see "The user's
// Coinbase account"), is the first 16 bytes of SHA-256 of a domain of its own,
// a zero byte and fixed-length parts, stamped as a version 4 UUID, which is the
// form Coinbase takes (idempotencyKey):
//
//   - for the deposit address, the user ID and the minute by the server's
//     clock, the Unix time divided by 60, as 8 bytes big-endian
//     (depositAddressKey). Enables at the same time so share the key and make
//     one address, and the key changes every minute, so that a refusal
//     Coinbase remembers under it, such as account_not_ready, is forgotten
//     within a minute, where under a key kept for the user it would be
//     remembered for as long as Coinbase keeps the key, 24 hours;
//   - for the payment method, the bank account's ID, the Plaid Item its
//     processor token was made on and Plaid's ID of the account there, each
//     hashed, and the time of the user's agreement sent with it, as 8 bytes
//     of Unix nanoseconds (paymentMethodKey). Those fix the request: Plaid
//     gives the same token for an account each time while it keeps both its
//     Item and its ID there, and the agreement's time stands for the whole
//     of it, version, IP address and user agent, since a user's agreement is
//     replaced only by a later one, whole (see Store.RecordAchAgreement). So
//     every try of the same request, in one enable or a later one, is sent
//     under the same key, and one whose answer was lost gets from Coinbase
//     the payment method it made; and a request that differs, on a new Item,
//     under a new Plaid account ID or with a new agreement, has a key of its
//     own, as Coinbase requires. Coinbase refusing the key all the same
//     (idempotency_error) says the key is made wrong: the RPC fails, and a
//     warning says so (see "Enabling a bank account").
//
// # Orphan payment methods
//
// A payment method whose request failed may have been made all the same
// (payments.MayHaveCreatedPaymentMethod), and one made may fail to be
// recorded. The enable does not look for it among the customer's payment
// methods, which name no bank account: the next enable of the account sends
// the same request under the same key, and Coinbase answers it with the
// payment method it made, which is then recorded (see "Idempotency keys").
//
// That fails only when the request has changed since, because the user agreed
// to the ACH authorization again, or when Coinbase no longer keeps the key.
// Coinbase then refuses the token, which makes one payment method only, as
// already_exists: the payment method is an orphan, which payouts never use,
// since they pay only the payment method recorded, and the account cannot be
// enabled until it has a new token: until its bank is linked again, on a new
// Item, or Plaid gives the account another ID. The enable records the account
// so (see "Linking the bank again"), logs a warning, and answers
// RELINK_REQUIRED.
//
// The account upkeep, not built yet, is to delete orphans, but only those of
// a token that is dead already: of an account no longer linked, linked again
// on another Item, or given another ID by Plaid. It never deletes a payment
// method made from the token an account has now, of the Item its link runs on
// now and the Plaid account ID it has there, recorded or not: Coinbase refuses
// a token whose payment method was deleted for good, so that account could
// never be enabled again with that token.
//
// # Linking the bank again
//
// A processor token backs one payment method at Coinbase for good, and Plaid
// gives the same token for an account each time while its link stays on the
// same Item and Plaid keeps the account's ID there. So once Coinbase cannot
// use an account's payment method for good, or the account's token made a
// payment method that was never recorded, the account cannot be enabled with
// that token again. It is RELINK_REQUIRED (BankAccountRelinkRequired),
// recorded with the token's Item and Plaid account ID (BankAccount.ItemID and
// PlaidAccountID), and enabling it is answered RELINK_REQUIRED at once (see
// "Enabling a bank account"), until the user links the bank again (see
// StartBankLink). That makes a new Item, with new tokens, and bank linking
// carries the link and its accounts over to it, keeping their IDs: the account
// is then NOT_ENABLED, as is every other account of the bank enabled on the
// old Item, and is enabled as after any link, with a new payment method.
// Should Plaid give the account another ID on the same Item first, as it may
// at a bank with tokenized account numbers, the account has a new token
// there, and is NOT_ENABLED and enabled again the same way. Nothing is written
// when either happens: the status is worked out from the Item and Plaid
// account ID recorded (see "Payout options").
//
// An enable records it when Coinbase answers already_exists (see "Orphan
// payment methods"), with the token's Item and Plaid account ID, with no
// payment method. The account upkeep, not built yet, is to record it for an
// account whose payment method Coinbase will never use again, as when it
// still cannot while the link has no problem, with the payment method's Item
// and Plaid account ID, keeping it.
//
// An account with a payment method made from the token it has now, of the
// Item its link runs on now and the Plaid account ID it has there, is never
// made NOT_ENABLED: the upkeep moves it to ENABLED, NEEDS_REPAIR or
// RELINK_REQUIRED only. An enable of it would send the same token, and
// Coinbase answers a request sent again under its key with the payment method
// it made, so it could record ENABLED again a payment method Coinbase cannot
// use. The store refuses an account not enabled that keeps a payment method
// (see BankAccount.Validate); one whose payment method was dropped it cannot
// tell from one never enabled, since it does not know the link's Item or the
// account's Plaid ID, so the rest of the rule is the upkeep's.
//
// # Payouts
//
// GetPayoutStatus returns one of the caller's payouts by its ID, and answers
// NOT_FOUND for one that is not theirs, another user's as well as no one's.
// ListPayouts pages through the caller's payouts, the latest started first
// (Store.ListPayouts). A page holds up to page_size payouts, at most
// maxPageSize, and maxPageSize when page_size is 0 or less, as the other pages
// of Flipcash's APIs do. The store is asked for one more than the page, so
// has_more is exact. The paging token is a version byte and the ID of the last
// payout of the page (encodePagingToken), and one that is not such is
// InvalidArgument. A token names only a position among the caller's own
// payouts, so one made for another user shows nothing of theirs.
//
// StartPayout, not built yet, is to accept a swap only to the user's deposit
// address once it is active, which is the only one they are shown, and to
// answer INVALID_SOURCE otherwise. The store enforces it, whatever the RPC
// checks: CreatePayout refuses a payout to any address but the user's active
// one (ErrDepositAddressMismatch).
//
// A payout is shown with what the API names (payoutProto): the bank account
// and bank as they were when it was started, its status, and its amounts in US
// dollars, each only once known. Where the worker is with it (Payout.Step),
// Coinbase's IDs, the deposit address and the requester's IP address stay on
// the server.
//
// # Failures
//
// Every failure of an RPC is Internal and logged as a warning, with the
// caller's user ID and, where there is one, the payout's or the bank account's
// ID, but for an enabling lease held and a processor token whose link moved on
// from it during the enable, which are Aborted (see "Enabling a bank
// account"), and a deposit address that cannot be had yet, which is
// Unavailable (see "The user's Coinbase account"); all three are logged as
// information. A request the server refuses is InvalidArgument: AuthorizeAch
// without a user agent it can record (see "The ACH authorization"), and
// ListPayouts with a paging token it did not give (see "Payouts"). A caller
// who stopped waiting gets their context's status instead.
//
// What Coinbase answered is logged by its status, error type and correlation
// ID alone (cdp.Error), never by its message, which may quote what was sent.
// No processor token, IP address or user agent is ever logged.
//
// # Not built
//
//   - StartPayout, which answers UNIMPLEMENTED.
//   - The worker that pays payouts and sends money back, Coinbase's webhooks,
//     the sweep of its transfers, and the account upkeep, which is to delete
//     the records of accounts no longer linked and orphan payment methods,
//     and check those that need repair, moving them to ENABLED or
//     RELINK_REQUIRED, never NOT_ENABLED (see "Linking the bank again"). Nor
//     is the server a LinkObserver of its Links yet.
//   - Replacing a deposit address Coinbase holds inactive, which the store
//     does not allow (see Store).
//   - Rate limiting of the RPCs.
//
// # Wiring
//
// The parent application creates the table (dynamodb.CreateTables), and
// registers the service with NewServer on the same bankplaid.Links the Bank
// service is built on; a kyccoinbase.StatusReader and the kyccoinbase.Store
// the Kyc service is built on; a payments.Client of the same Coinbase project
// as the Kyc service's customers.Client, under a CDP API key that never leaves
// the server, never the one ThirdParty.GetJwt signs with, whose http.Client
// times a call out well within enableTimeout; the IPResolver that fits its
// ingress, as for the Kyc service (client.ResolveIPAddr behind OCP's gRPC
// app); and a Config from its own configuration: the ACH authorization's
// version ID and text, and the limits. NewServer refuses a Config that is not
// valid (Config.Validate). Plaid's coinbase processor must be enabled for
// Flipcash at Plaid, and Plaid processor tokens at Coinbase.
//
// The server logs no IP address or user agent, and what runs in front of it
// must not either: nothing may log a request's metadata for this service,
// which carries both (x-forwarded-for and user-agent).
package coinbase

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	"github.com/code-payments/flipcash2-server/account"
	"github.com/code-payments/flipcash2-server/auth"
	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
	"github.com/code-payments/flipcash2-server/cdp/payments"
	kyccoinbase "github.com/code-payments/flipcash2-server/kyc/coinbase"
	"github.com/code-payments/flipcash2-server/model"
	ocp_client "github.com/code-payments/ocp-server/grpc/client"
)

const (
	// MaxAchTextLength is the longest ACH authorization text, in characters,
	// as AchAuthorization.text allows.
	MaxAchTextLength = 16384

	// maxPageSize bounds a ListPayouts page, as ListPayoutsRequest says, and
	// is the size of one whose page_size is 0 or less.
	maxPageSize = 100
)

// Config is what the parent application configures the service with (see
// "Wiring" in the package comment).
type Config struct {
	// AchAuthorization is the version of the ACH authorization in force (see
	// "The ACH authorization" in the package comment).
	AchAuthorization AchAuthorization

	// MinPayoutCents and MaxPayoutCents are the smallest and the largest a
	// single payout can be, in whole US cents, nil for no such limit. A limit
	// set is at least 1 cent, and the smallest is at most the largest.
	MinPayoutCents *uint64
	MaxPayoutCents *uint64
}

// AchAuthorization is a version of the text in which a user authorizes
// payments to their bank accounts over ACH (see AchAuthorization in
// flipcash.offramp.coinbase.v1).
type AchAuthorization struct {
	// VersionID identifies the text, to the app and to Coinbase: 1 to
	// MaxAchVersionIDLength characters of UTF-8, not blank.
	VersionID string

	// Text is what the user is shown, whole and unchanged: 1 to
	// MaxAchTextLength characters of UTF-8, not blank.
	Text string
}

// Validate reports whether c can be served.
func (c Config) Validate() error {
	if err := validateConfigText("ach authorization version id", c.AchAuthorization.VersionID, MaxAchVersionIDLength); err != nil {
		return err
	}
	if err := validateConfigText("ach authorization text", c.AchAuthorization.Text, MaxAchTextLength); err != nil {
		return err
	}
	switch {
	case c.MinPayoutCents != nil && *c.MinPayoutCents == 0, c.MaxPayoutCents != nil && *c.MaxPayoutCents == 0:
		return errors.New("a payout limit is at least 1 cent: leave it unset for none")
	case c.MinPayoutCents != nil && c.MaxPayoutCents != nil && *c.MinPayoutCents > *c.MaxPayoutCents:
		return errors.New("the smallest payout is over the largest")
	}
	return nil
}

// clone returns a copy of c that shares nothing with it.
func (c Config) clone() Config {
	c.MinPayoutCents = cloneCents(c.MinPayoutCents)
	c.MaxPayoutCents = cloneCents(c.MaxPayoutCents)
	return c
}

func validateConfigText(name, text string, maxLength int) error {
	if strings.TrimSpace(text) == "" || !utf8.ValidString(text) || utf8.RuneCountInString(text) > maxLength {
		return fmt.Errorf("%s must be 1 to %d characters of utf-8, not blank", name, maxLength)
	}
	return nil
}

// ServerOption configures a Server at construction.
type ServerOption func(*Server)

// WithClock sets the clock that stamps ACH agreements and times enabling
// leases. For tests.
func WithClock(now func() time.Time) ServerOption {
	return func(s *Server) { s.now = now }
}

// Server serves the Offramp service. See the package comment.
type Server struct {
	log *zap.Logger

	authz    auth.Authorizer
	accounts account.Store

	store       Store
	links       *bankplaid.Links
	kyc         *kyccoinbase.StatusReader
	kycStore    kyccoinbase.Store
	payments    *payments.Client
	requesterIP ocp_client.IPResolver

	// processorTokens is where EnableBankAccount gets processor tokens: the
	// links' CreateProcessorToken for Plaid's coinbase processor, unless
	// WithProcessorTokenSource says otherwise.
	processorTokens ProcessorTokenSource

	config Config
	now    func() time.Time

	offrampcoinbasepb.UnimplementedOfframpServer
}

// NewServer returns an Offramp server, or an error for a config that is not
// valid. Every argument is required: accounts is what the staff gate reads,
// links are the Links the Bank service is built on, kyc and kycStore are a
// StatusReader and the store the Kyc service is built on, cdpPayments is a
// client for Coinbase's payment APIs, and requesterIP resolves the end user's
// address behind each request. See "Wiring" in the package comment.
func NewServer(
	log *zap.Logger,
	authz auth.Authorizer,
	accounts account.Store,
	store Store,
	links *bankplaid.Links,
	kyc *kyccoinbase.StatusReader,
	kycStore kyccoinbase.Store,
	cdpPayments *payments.Client,
	requesterIP ocp_client.IPResolver,
	config Config,
	opts ...ServerOption,
) (*Server, error) {
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid offramp config: %w", err)
	}
	s := &Server{
		log:         log,
		authz:       authz,
		accounts:    accounts,
		store:       store,
		links:       links,
		kyc:         kyc,
		kycStore:    kycStore,
		payments:    cdpPayments,
		requesterIP: requesterIP,
		processorTokens: func(ctx context.Context, userID *commonpb.UserId, accountID bankplaid.AccountID) (*bankplaid.ProcessorToken, error) {
			return links.CreateProcessorToken(ctx, userID, accountID, coinbaseProcessor)
		},
		config: config.clone(),
		now:    time.Now,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// resolveRequesterIP resolves the end user's address and checks it may be
// sent to Coinbase, as the Kyc service does. Either failing is a deployment
// fault, Internal, logged without the address.
func (s *Server) resolveRequesterIP(ctx context.Context, log *zap.Logger) (netip.Addr, error) {
	ip, err := s.requesterIP(ctx)
	if err != nil {
		log.Warn("Failed to resolve requester ip address; check the resolver against the ingress", zap.Error(err))
		return netip.Addr{}, status.Error(codes.Internal, "failed to resolve requester ip address")
	}
	if !kyccoinbase.ValidRequesterIP(ip) {
		log.Warn("Requester ip address is not one an end user connects from; check the resolver against the ingress")
		return netip.Addr{}, status.Error(codes.Internal, "failed to resolve requester ip address")
	}
	return ip, nil
}

// requestLog is the logger for one request.
func (s *Server) requestLog(userID *commonpb.UserId) *zap.Logger {
	return s.log.With(zap.String("user_id", model.UserIDString(userID)))
}

// staffOnly is the transitional staff gate: false for a caller who is not
// staff, who is answered DENIED.
func (s *Server) staffOnly(ctx context.Context, userID *commonpb.UserId) (bool, error) {
	isStaff, err := s.accounts.IsStaff(ctx, userID)
	if err != nil {
		return false, fmt.Errorf("getting staff flag: %w", err)
	}
	return isStaff, nil
}

// failed logs an RPC that could not do what, and returns its gRPC error:
// Internal whatever went wrong, or ctx's status when it is the caller who
// stopped waiting. An error that is only the caller going away is not logged.
// Every error that reaches here is safe to log: none holds an IP address or a
// user agent.
func (s *Server) failed(ctx context.Context, log *zap.Logger, what string, err error) error {
	ended := ctx.Err()
	if !errors.Is(ended, context.Canceled) || !errors.Is(err, context.Canceled) {
		log.Warn("Failed to "+what, zap.Error(err))
	}
	return failure(ctx, what)
}

// failure is failed's gRPC error, for a failure logged in its own words.
func failure(ctx context.Context, what string) error {
	if ended := ctx.Err(); ended != nil {
		return status.FromContextError(ended).Err()
	}
	return status.Error(codes.Internal, "failed to "+what)
}
