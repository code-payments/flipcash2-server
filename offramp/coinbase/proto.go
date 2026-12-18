package coinbase

import (
	"crypto/ed25519"
	"errors"
	"slices"

	"github.com/mr-tron/base58"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/common/v1"
	offrampcoinbasepb "github.com/code-payments/flipcash2-protobuf-api/generated/go/offramp/coinbase/v1"

	bankplaid "github.com/code-payments/flipcash2-server/bank/plaid"
)

// usdCurrency is the currency of every amount the API carries.
const usdCurrency = "usd"

// pagingTokenVersion is the first byte of a ListPayouts paging token (see
// encodePagingToken).
const pagingTokenVersion = 1

// payoutAccountProto is one of a link's accounts as GetPayoutOptions lists it,
// in state (see accountState). The account and its bank are shown as the Bank
// service shows them.
func payoutAccountProto(link *bankplaid.BankLink, account *bankplaid.BankAccount, state BankAccountState) *offrampcoinbasepb.PayoutAccount {
	return &offrampcoinbasepb.PayoutAccount{
		BankAccount: bankplaid.AccountProto(account),
		BankLinkId:  bankplaid.LinkIDProto(link.ID),
		Institution: bankplaid.InstitutionProto(link),
		Status:      state.toProto(),
	}
}

func (s BankAccountState) toProto() offrampcoinbasepb.PayoutAccount_Status {
	switch s {
	case BankAccountNotEnabled:
		return offrampcoinbasepb.PayoutAccount_NOT_ENABLED
	case BankAccountEnabled:
		return offrampcoinbasepb.PayoutAccount_ENABLED
	case BankAccountRefused:
		return offrampcoinbasepb.PayoutAccount_REFUSED
	case BankAccountNeedsRepair:
		return offrampcoinbasepb.PayoutAccount_NEEDS_REPAIR
	case BankAccountRelinkRequired:
		return offrampcoinbasepb.PayoutAccount_RELINK_REQUIRED
	}
	return offrampcoinbasepb.PayoutAccount_UNKNOWN
}

func (a AchAuthorization) toProto() *offrampcoinbasepb.AchAuthorization {
	return &offrampcoinbasepb.AchAuthorization{VersionId: a.VersionID, Text: a.Text}
}

// depositAddressProto is a deposit address as the API carries it: the 32
// bytes of the Solana address.
func depositAddressProto(address string) (*commonpb.PublicKey, error) {
	key, err := base58.Decode(address)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return nil, errors.New("deposit address is not a solana address")
	}
	return &commonpb.PublicKey{Value: key}, nil
}

// payoutProto is a payout as the API shows it: what it was started with, but
// for its deposit address and requester's IP address, where it stands, and
// its amounts once known. The worker's step and Coinbase's IDs are not shown.
// Its account and bank are shown as the Bank service shows an account, as they
// were when it was started.
func payoutProto(p *Payout) *offrampcoinbasepb.Payout {
	paid := p.Account
	return &offrampcoinbasepb.Payout{
		Id: &offrampcoinbasepb.PayoutId{Value: slices.Clone(p.ID[:])},
		Source: &offrampcoinbasepb.PayoutSource{Kind: &offrampcoinbasepb.PayoutSource_SwapId{
			SwapId: &commonpb.SwapId{Value: slices.Clone(p.SwapID[:])},
		}},
		BankAccount: bankplaid.AccountProto(&bankplaid.BankAccount{
			ID:            paid.ID,
			SharedAccount: bankplaid.SharedAccount{Name: paid.Name, Mask: paid.Mask, Type: paid.Type},
			LinkedAt:      paid.LinkedAt,
		}),
		Institution:    bankplaid.InstitutionProto(&bankplaid.BankLink{InstitutionID: paid.InstitutionID, InstitutionName: paid.InstitutionName}),
		Status:         p.Status.toProto(),
		Amount:         usdProto(p.AmountCents),
		BankAmount:     optionalUSDProto(p.BankAmountCents),
		ReturnReason:   p.ReturnReason.toProto(),
		ReturnedAmount: optionalUSDProto(p.ReturnedAmountCents),
		StartedAt:      timestamppb.New(p.StartedAt),
	}
}

func (s PayoutStatus) toProto() offrampcoinbasepb.Payout_Status {
	switch s {
	case PayoutAwaitingDeposit:
		return offrampcoinbasepb.Payout_AWAITING_DEPOSIT
	case PayoutPaying:
		return offrampcoinbasepb.Payout_PAYING
	case PayoutPaid:
		return offrampcoinbasepb.Payout_PAID
	case PayoutReturning:
		return offrampcoinbasepb.Payout_RETURNING
	case PayoutReturned:
		return offrampcoinbasepb.Payout_RETURNED
	case PayoutCanceled:
		return offrampcoinbasepb.Payout_CANCELED
	}
	return offrampcoinbasepb.Payout_UNKNOWN
}

func (r ReturnReason) toProto() offrampcoinbasepb.Payout_ReturnReason {
	switch r {
	case ReturnReasonNotPaid:
		return offrampcoinbasepb.Payout_NOT_PAID
	case ReturnReasonSentBack:
		return offrampcoinbasepb.Payout_SENT_BACK
	}
	return offrampcoinbasepb.Payout_NONE
}

// usdProto is an amount in whole US cents as the API carries it.
func usdProto(cents uint64) *commonpb.FiatPaymentAmount {
	return &commonpb.FiatPaymentAmount{Currency: usdCurrency, NativeAmount: float64(cents) / 100}
}

// optionalUSDProto is usdProto of an amount that may not be known, nil for
// one that is not.
func optionalUSDProto(cents *uint64) *commonpb.FiatPaymentAmount {
	if cents == nil {
		return nil
	}
	return usdProto(*cents)
}

// encodePagingToken is the ListPayouts token of a page whose last payout is
// id: pagingTokenVersion, then the ID.
func encodePagingToken(id PayoutID) *commonpb.PagingToken {
	return &commonpb.PagingToken{Value: append([]byte{pagingTokenVersion}, id[:]...)}
}

// decodePagingToken returns the payout ID a ListPayouts token holds, or false
// for one encodePagingToken did not make.
func decodePagingToken(token *commonpb.PagingToken) (PayoutID, bool) {
	b := token.GetValue()
	if len(b) != 1+len(PayoutID{}) || b[0] != pagingTokenVersion {
		return PayoutID{}, false
	}
	return PayoutID(b[1:]), true
}
