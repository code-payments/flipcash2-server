package plaid

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
)

// The messages of flipcash.bank.plaid.v1 that other services carry too, as a
// payout service does an account and its bank. Each is built here alone, so
// another service shows an account as the Bank service does.

// LinkIDProto is a link's ID as the API carries it.
func LinkIDProto(id LinkID) *bankplaidpb.BankLinkId {
	return &bankplaidpb.BankLinkId{Value: id[:]}
}

// InstitutionProto is the bank a link is at, as the API carries it.
func InstitutionProto(link *BankLink) *bankplaidpb.Institution {
	return &bankplaidpb.Institution{Id: link.InstitutionID, Name: link.InstitutionName}
}

// AccountProto is one of a link's accounts as the API carries it, as it is
// among its link's in ListBankLinks.
func AccountProto(account *BankAccount) *bankplaidpb.BankAccount {
	return &bankplaidpb.BankAccount{
		Id:          &bankplaidpb.BankAccountId{Value: account.ID[:]},
		Name:        account.Name,
		Mask:        account.Mask,
		AccountType: account.Type.toProto(),
		LinkedAt:    timestamppb.New(account.LinkedAt),
	}
}

// toProto is the link as a client is shown it as of now.
func (l *BankLink) toProto(now time.Time) *bankplaidpb.BankLink {
	out := &bankplaidpb.BankLink{
		Id:          LinkIDProto(l.ID),
		Institution: InstitutionProto(l),
		LinkedAt:    timestamppb.New(l.LinkedAt),
		NextAction:  nextAction(l, now),
	}
	if at := l.relinkBy(); at != nil {
		out.RelinkBy = timestamppb.New(*at)
	}
	for _, a := range l.Accounts {
		out.Accounts = append(out.Accounts, AccountProto(a))
	}
	return out
}

func (t AccountType) toProto() bankplaidpb.AccountType {
	switch t {
	case AccountTypeChecking:
		return bankplaidpb.AccountType_ACCOUNT_TYPE_CHECKING
	case AccountTypeSavings:
		return bankplaidpb.AccountType_ACCOUNT_TYPE_SAVINGS
	}
	return bankplaidpb.AccountType_ACCOUNT_TYPE_UNKNOWN
}
