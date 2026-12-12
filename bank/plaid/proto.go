package plaid

import (
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	bankplaidpb "github.com/code-payments/flipcash2-protobuf-api/generated/go/bank/plaid/v1"
)

// toProto is the link as a client is shown it as of now.
func (l *BankLink) toProto(now time.Time) *bankplaidpb.BankLink {
	out := &bankplaidpb.BankLink{
		Id:          &bankplaidpb.BankLinkId{Value: l.ID[:]},
		Institution: &bankplaidpb.Institution{Id: l.InstitutionID, Name: l.InstitutionName},
		LinkedAt:    timestamppb.New(l.LinkedAt),
		NextAction:  nextAction(l, now),
	}
	if at := l.relinkBy(); at != nil {
		out.RelinkBy = timestamppb.New(*at)
	}
	for _, a := range l.Accounts {
		out.Accounts = append(out.Accounts, &bankplaidpb.BankAccount{
			Id:          &bankplaidpb.BankAccountId{Value: a.ID[:]},
			Name:        a.Name,
			Mask:        a.Mask,
			AccountType: a.Type.toProto(),
			LinkedAt:    timestamppb.New(a.LinkedAt),
		})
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
