package paymentstest

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mr-tron/base58"

	"github.com/code-payments/flipcash2-server/cdp/payments"
)

const (
	quoteLifetime = 24 * time.Hour

	// Amounts are held in millionths, the most precise either asset goes.
	microsPerUnit = 1_000_000
	microsPerCent = microsPerUnit / 100
)

type fee struct {
	feeType string
	micros  int64
	asset   string
}

// party is one end of a transfer: an account, a payment method, or an address
// on Solana.
type party struct {
	accountID       string
	paymentMethodID string
	address         string
	asset           payments.Asset
}

type transfer struct {
	id           string
	status       payments.TransferStatus
	source       party
	target       party
	sourceMicros int64
	targetMicros int64
	// fees is nil when nothing is said of them.
	fees []fee
	// targetNamed is whether the amount asked for was the target's.
	targetNamed bool
	// estimated is whether it was quoted with an estimate in place of final
	// values: see priceable.
	estimated bool
	// expired tells a quote that ran out from one that failed executing.
	expired bool

	createdAt   time.Time
	updatedAt   time.Time
	expiresAt   time.Time
	executedAt  time.Time
	completedAt time.Time

	failureCode payments.FailureCode

	// depositAddressID is set on a deposit.
	depositAddressID string
	// returnOf is set on the return of a withdrawal, and returned on the
	// withdrawal.
	returnOf *payments.AchReturn
	returned bool
}

// newTransfer returns a quoted transfer, not yet among the fake's.
func (s *Server) newTransfer(source, target party, sourceMicros, targetMicros int64) *transfer {
	now := s.now()
	return &transfer{
		id:           numberedID("transfer", len(s.transfers)+1),
		status:       payments.TransferStatusQuoted,
		source:       source,
		target:       target,
		sourceMicros: sourceMicros,
		targetMicros: targetMicros,
		createdAt:    now,
		updatedAt:    now,
		expiresAt:    now.Add(quoteLifetime),
	}
}

// SetFees sets the fees of every transfer created from now on. Until it is
// called a transfer says nothing of fees, as in the Sandbox; with no fees
// given, it says that there are none.
func (s *Server) SetFees(fees ...payments.Fee) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fees = []fee{}
	for _, f := range fees {
		s.fees = append(s.fees, fee{feeType: string(f.Type), micros: mustParseMicros(f.Amount), asset: string(f.Asset)})
	}
}

// CompleteTransfer completes a transfer that is processing. It reports
// whether one was there.
func (s *Server) CompleteTransfer(transferID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.findTransfer(transferID)
	if t == nil || t.status != payments.TransferStatusProcessing {
		return false
	}
	s.complete(t)
	return true
}

func (s *Server) complete(t *transfer) {
	t.status = payments.TransferStatusCompleted
	t.completedAt = s.now()
	t.updatedAt = t.completedAt
	if t.executedAt.IsZero() { // a deposit, or a return
		t.executedAt = t.completedAt
	}
}

// FailTransfer fails a transfer that is processing and puts the money back.
// It reports whether one was there.
func (s *Server) FailTransfer(transferID string, code payments.FailureCode) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.findTransfer(transferID)
	if t == nil || t.status != payments.TransferStatusProcessing {
		return false
	}
	s.findAccount(t.source.accountID).add(t.source.asset, t.sourceMicros)
	s.fail(t, code)
	return true
}

// ReturnWithdrawal makes the bank send a completed withdrawal back, for an ACH
// return code and its reason ("R23", "Credit Entry Refused by Receiver"). What
// the bank received is credited to the account in US dollars. It returns the ID
// of the transfer that brings it back, and reports whether there was such a
// withdrawal, not returned before.
func (s *Server) ReturnWithdrawal(transferID, code, reason string) (returnID string, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w := s.findTransfer(transferID)
	if w == nil || w.status != payments.TransferStatusCompleted || w.target.paymentMethodID == "" || w.returned {
		return "", false
	}
	w.returned = true
	t := s.newTransfer(w.target, party{accountID: w.source.accountID, asset: payments.AssetUSD}, w.targetMicros, w.targetMicros)
	t.returnOf = &payments.AchReturn{TransferID: w.id, Code: code, Reason: reason}
	s.transfers = append(s.transfers, t)
	s.findAccount(w.source.accountID).add(payments.AssetUSD, w.targetMicros)
	s.complete(t)
	return t.id, true
}

// ExpireQuote makes a quote run out now, without moving the clock. It reports
// whether one was there.
func (s *Server) ExpireQuote(transferID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireQuotes()
	t := s.findTransfer(transferID)
	if t == nil || t.status != payments.TransferStatusQuoted {
		return false
	}
	s.expire(t)
	return true
}

// expireQuotes expires the quotes whose time is up.
func (s *Server) expireQuotes() {
	now := s.now()
	for _, t := range s.transfers {
		if t.status == payments.TransferStatusQuoted && !now.Before(t.expiresAt) {
			s.expire(t)
		}
	}
}

func (s *Server) expire(t *transfer) {
	t.expired = true
	s.fail(t, payments.FailureCodeGenericFailure)
}

func (s *Server) fail(t *transfer, code payments.FailureCode) {
	t.status = payments.TransferStatusFailed
	t.failureCode = code
	t.updatedAt = s.now()
}

func (s *Server) findTransfer(id string) *transfer {
	for _, t := range s.transfers {
		if t.id == id {
			return t
		}
	}
	return nil
}

type wireCreateTransfer struct {
	Source *struct {
		AccountID *string `json:"accountId"`
		Asset     *string `json:"asset"`
	} `json:"source"`
	Target     *wireCreateTransferTarget `json:"target"`
	Amount     *string                   `json:"amount"`
	Asset      *string                   `json:"asset"`
	AmountType *string                   `json:"amountType"`
	Execute    *bool                     `json:"execute"`
	Compliance *wireCompliance           `json:"compliance"`
}

// wireCreateTransferTarget is a payment method, or an address on a network,
// and never some of each.
type wireCreateTransferTarget struct {
	PaymentMethodID *string `json:"paymentMethodId"`
	Address         *string `json:"address"`
	Network         *string `json:"network"`
	Asset           *string `json:"asset"`
}

func (t *wireCreateTransferTarget) valid() bool {
	if t == nil || absent(t.Asset) {
		return false
	}
	if t.PaymentMethodID != nil {
		return t.Address == nil && t.Network == nil && idPatterns["payment-methods"].MatchString(*t.PaymentMethodID)
	}
	if absent(t.Address, t.Network) || *t.Network != "solana" {
		return false
	}
	address, err := base58.Decode(*t.Address)
	return err == nil && len(address) == 32
}

func (s *Server) createTransfer(body []byte) response {
	refuse := func(errorType, message string) response {
		return s.api.Error(http.StatusBadRequest, errorType, message)
	}

	var req wireCreateTransfer
	if !decodeStrict(body, &req) || req.Source == nil || !req.Target.valid() || req.Execute == nil ||
		absent(req.Source.AccountID, req.Source.Asset, req.Amount, req.Asset) ||
		!idPatterns["accounts"].MatchString(*req.Source.AccountID) {
		return s.invalidRequest("Invalid request. Please check the request body and parameters.")
	}
	if problem := req.Compliance.problem(); problem != "" {
		return s.invalidRequest(problem)
	}
	source := party{accountID: *req.Source.AccountID, asset: payments.Asset(*req.Source.Asset)}
	target := party{asset: payments.Asset(*req.Target.Asset)}
	wantTarget := payments.AssetUSDC
	if req.Target.PaymentMethodID != nil {
		target.paymentMethodID = *req.Target.PaymentMethodID
		wantTarget = payments.AssetUSD
	} else {
		target.address = *req.Target.Address
	}
	amountType, amountAsset := "source", source.asset
	if req.AmountType != nil {
		amountType = *req.AmountType
	}
	switch amountType {
	case "source":
	case "target":
		amountAsset = target.asset
	default:
		return s.invalidRequest(`amountType: value is not one of the allowed values ["source","target"]`)
	}
	if payments.Asset(*req.Asset) != amountAsset {
		return refuse("asset_mismatch", fmt.Sprintf("asset must match the asset of the %s.", amountType))
	}
	if _, ok := findAsset(source.asset); !ok {
		return refuse("source_asset_not_supported", "The source asset is not supported.")
	}
	if target.asset != wantTarget {
		return refuse("target_asset_not_supported", "The target asset is not supported.")
	}
	if s.findAccount(source.accountID) == nil {
		return s.invalidRequest("The source account does not exist.")
	}
	named, _ := findAsset(amountAsset)
	amount, decimals, ok := parseMicros(*req.Amount)
	if !ok || decimals > named.decimals || amount == 0 {
		return s.invalidRequest("The transfer amount is invalid.")
	}
	var fees int64
	for _, f := range s.fees {
		fees += f.micros
	}
	sourceMicros, targetMicros := amount, amount-fees
	if amountType == "target" {
		sourceMicros, targetMicros = amount+fees, amount
	}
	if target.asset == payments.AssetUSD {
		targetMicros -= targetMicros % microsPerCent
	}
	if targetMicros <= 0 {
		return s.invalidRequest("The transfer amount does not cover its fees.")
	}

	t := s.newTransfer(source, target, sourceMicros, targetMicros)
	t.fees, t.targetNamed, t.estimated = s.fees, amountType == "target", !s.priceable(t)
	if refusal := s.checkTransfer(t); refusal != nil {
		return *refusal
	}
	s.transfers = append(s.transfers, t)
	if *req.Execute && !s.execute(t) {
		return s.api.Failure(http.StatusInternalServerError)
	}
	return jsonResponse(http.StatusOK, t.toWire())
}

// priceable reports whether a transfer gets its final values at once. A
// withdrawal of USDC does only if the account holds as many US dollars
// already, though it takes none of them.
func (s *Server) priceable(t *transfer) bool {
	return t.source.asset == payments.AssetUSD || t.target.paymentMethodID == "" ||
		s.findAccount(t.source.accountID).balances[payments.AssetUSD] >= t.targetMicros
}

// checkTransfer refuses a transfer that cannot be created as things stand.
func (s *Server) checkTransfer(t *transfer) *response {
	m := s.findPaymentMethod(t.target.paymentMethodID)
	if t.target.paymentMethodID != "" && (m == nil || m.customerID != s.findAccount(t.source.accountID).customerID || !m.active) {
		refusal := s.invalidRequest("The payment method cannot be used for this transfer.")
		return &refusal
	}
	return s.checkSource(t)
}

// checkSource refuses a transfer that its account cannot pay for. It is all
// that is checked again when a quote is executed.
func (s *Server) checkSource(t *transfer) *response {
	a := s.findAccount(t.source.accountID)
	var problem string
	if _, customerExists := s.customers[a.customerID]; !customerExists {
		problem = "The customer is in an invalid state for this transfer."
	} else if a.balances[t.source.asset] < t.sourceMicros {
		problem = "Insufficient funds in the source account."
	} else {
		return nil
	}
	refusal := s.invalidRequest(problem)
	return &refusal
}

// execute starts a transfer, or reports that Coinbase cannot: it fails to
// execute one for an exact amount that it could not price.
func (s *Server) execute(t *transfer) bool {
	if t.targetNamed && t.estimated {
		return false
	}
	s.findAccount(t.source.accountID).add(t.source.asset, -t.sourceMicros)
	t.status = payments.TransferStatusProcessing
	t.executedAt = s.now()
	t.updatedAt = t.executedAt
	return true
}

func (s *Server) executeTransfer(id string, body []byte) response {
	var req struct {
		Compliance *wireCompliance `json:"compliance"`
	}
	if !decodeStrict(body, &req) {
		return s.invalidRequest("Invalid request. Please check the request body and parameters.")
	}
	if problem := req.Compliance.problem(); problem != "" {
		return s.invalidRequest(problem)
	}
	t := s.findTransfer(id)
	switch {
	case t == nil:
		return s.notFound("Transfer")
	case t.expired:
		return s.api.Error(http.StatusBadRequest, "transfer_quote_expired", "The transfer quote has expired.")
	case t.status == payments.TransferStatusFailed:
		return s.invalidRequest("The transfer has failed.")
	case t.status == payments.TransferStatusQuoted:
		if refusal := s.checkSource(t); refusal != nil {
			return *refusal
		}
		if !s.execute(t) {
			return s.api.Failure(http.StatusInternalServerError)
		}
	}
	return jsonResponse(http.StatusOK, t.toWire())
}

func (s *Server) getTransfer(id string) response {
	t := s.findTransfer(id)
	if t == nil {
		return s.notFound("Transfer")
	}
	return jsonResponse(http.StatusOK, t.toWire())
}

func (s *Server) listTransfers(query url.Values) response {
	pageSize, after, problem := parseList(query, "accountId", "status", "updatedAfter")
	if problem != "" {
		return s.invalidRequest(problem)
	}
	accountID, status := query.Get("accountId"), query.Get("status")
	if accountID != "" && !idPatterns["accounts"].MatchString(accountID) {
		return s.invalidRequest("Invalid query parameters.")
	}
	switch payments.TransferStatus(status) {
	case "", payments.TransferStatusQuoted, payments.TransferStatusProcessing, payments.TransferStatusCompleted, payments.TransferStatusFailed:
	default:
		return s.invalidRequest("Invalid query parameters.")
	}
	var updatedAfter time.Time
	if query.Has("updatedAfter") {
		var err error
		if updatedAfter, err = time.Parse(time.RFC3339, query.Get("updatedAfter")); err != nil {
			return s.invalidRequest("Invalid query parameters.")
		}
	}
	var matching []*transfer
	for _, t := range s.transfers {
		if (accountID == "" || t.source.accountID == accountID || t.target.accountID == accountID) &&
			(status == "" || string(t.status) == status) && !t.updatedAt.Before(updatedAfter) {
			matching = append(matching, t)
		}
	}

	transfers, next := page(matching, func(t *transfer) string { return t.id }, pageSize, after)
	out := wireTransferPage{Transfers: []wireTransfer{}, NextPageToken: next}
	for _, t := range transfers {
		out.Transfers = append(out.Transfers, t.toWire())
	}
	return jsonResponse(http.StatusOK, out)
}

type wireTransferPage struct {
	Transfers     []wireTransfer `json:"transfers"`
	NextPageToken string         `json:"nextPageToken,omitempty"`
}

// wirePricing is what Coinbase gives on the transfer when it can guarantee
// it, and in its estimate when it cannot. Fees is a pointer to tell no fees
// from fees not given.
type wirePricing struct {
	TargetAmount string               `json:"targetAmount,omitempty"`
	TargetAsset  string               `json:"targetAsset,omitempty"`
	Fees         *[]map[string]string `json:"fees,omitempty"`
}

type wireEstimate struct {
	wirePricing
	ExchangeRate map[string]string `json:"exchangeRate,omitempty"`
	EstimatedAt  string            `json:"estimatedAt"`
}

type wireTransfer struct {
	TransferID   string            `json:"transferId"`
	Status       string            `json:"status"`
	Source       map[string]string `json:"source"`
	Target       map[string]string `json:"target"`
	SourceAmount string            `json:"sourceAmount,omitempty"`
	SourceAsset  string            `json:"sourceAsset,omitempty"`
	wirePricing
	ExchangeRate   map[string]string `json:"exchangeRate,omitempty"`
	Estimate       *wireEstimate     `json:"estimate,omitempty"`
	ExpiresAt      string            `json:"expiresAt,omitempty"`
	ExecutedAt     string            `json:"executedAt,omitempty"`
	CompletedAt    string            `json:"completedAt,omitempty"`
	CreatedAt      string            `json:"createdAt"`
	UpdatedAt      string            `json:"updatedAt"`
	FailureReason  string            `json:"failureReason,omitempty"`
	FailureDetails map[string]string `json:"failureDetails,omitempty"`
	Details        map[string]any    `json:"details,omitempty"`
}

func (p party) toWire() map[string]string {
	w := map[string]string{"asset": string(p.asset)}
	switch {
	case p.accountID != "":
		w["accountId"] = p.accountID
	case p.paymentMethodID != "":
		w["paymentMethodId"] = p.paymentMethodID
	default:
		w["address"], w["network"] = p.address, "solana"
	}
	return w
}

func (t *transfer) toWire() wireTransfer {
	optionalStamp := func(at time.Time) string {
		if at.IsZero() {
			return ""
		}
		return stamp(at)
	}
	completed := t.status == payments.TransferStatusCompleted
	w := wireTransfer{
		TransferID:  t.id,
		Status:      string(t.status),
		Source:      t.source.toWire(),
		Target:      t.target.toWire(),
		ExecutedAt:  optionalStamp(t.executedAt),
		CompletedAt: optionalStamp(t.completedAt),
		CreatedAt:   stamp(t.createdAt),
		UpdatedAt:   stamp(t.updatedAt),
		Details:     make(map[string]any),
	}

	// Coinbase gives what it can guarantee on the transfer, and the rest in an
	// estimate. The end the amount was asked for is known from the start.
	final := !t.estimated || completed
	if final || !t.targetNamed {
		w.SourceAmount, w.SourceAsset = formatMicros(t.sourceMicros), string(t.source.asset)
	}
	var pricing wirePricing
	if t.fees != nil {
		fees := []map[string]string{}
		for _, f := range t.fees {
			fees = append(fees, map[string]string{"type": f.feeType, "amount": formatMicros(f.micros), "asset": f.asset})
		}
		pricing.Fees = &fees
	}
	target := wirePricing{TargetAmount: formatMicros(t.targetMicros), TargetAsset: string(t.target.asset), Fees: pricing.Fees}
	var rate map[string]string
	if t.source.asset != t.target.asset {
		rate = map[string]string{"sourceAsset": string(t.source.asset), "targetAsset": string(t.target.asset), "rate": "1"}
	}
	switch {
	case final:
		w.wirePricing, w.ExchangeRate = target, rate
	case t.targetNamed:
		w.TargetAmount, w.TargetAsset = target.TargetAmount, target.TargetAsset
	default:
		w.ExchangeRate = rate
	}
	if t.estimated {
		w.Estimate = &wireEstimate{EstimatedAt: stamp(t.createdAt)}
		if t.targetNamed {
			w.Estimate.wirePricing, w.Estimate.ExchangeRate = pricing, rate
		} else {
			w.Estimate.wirePricing = target
		}
	}

	switch t.status {
	case payments.TransferStatusQuoted:
		w.ExpiresAt = stamp(t.expiresAt)
	case payments.TransferStatusFailed:
		w.FailureReason = "The transfer failed."
		w.FailureDetails = map[string]string{
			"failureCode":    string(t.failureCode),
			"failureMessage": "The transfer failed.",
			"failureLink":    "https://docs.cdp.coinbase.com/api-reference/v2/failures#" + string(t.failureCode),
		}
	}
	if t.depositAddressID != "" {
		w.Details["depositDestination"] = map[string]string{"id": t.depositAddressID}
	}
	if completed && (t.source.address != "" || t.target.address != "") {
		w.Details["onchainTransactions"] = []map[string]string{{"network": "solana", "transactionHash": fakeBase58(t.id)}}
	}
	if t.returnOf != nil {
		w.Details["achReturnOf"] = map[string]string{
			"transferId":   t.returnOf.TransferID,
			"returnCode":   t.returnOf.Code,
			"returnReason": t.returnOf.Reason,
		}
	}
	return w
}

// parseMicros reads a decimal amount in millionths, and how many decimal
// places it was written with.
func parseMicros(amount string) (micros int64, decimals int, ok bool) {
	whole, fraction, _ := strings.Cut(strings.TrimPrefix(amount, "+"), ".")
	if len(whole) > 12 || len(fraction) > 6 {
		return 0, 0, false
	}
	micros, err := strconv.ParseInt(whole+fraction+strings.Repeat("0", 6-len(fraction)), 10, 64)
	return micros, len(fraction), err == nil && micros >= 0
}

func mustParseMicros(amount string) int64 {
	micros, _, ok := parseMicros(amount)
	if !ok {
		panic(fmt.Sprintf("paymentstest: %q is not an amount", amount))
	}
	return micros
}

func formatMicros(micros int64) string {
	whole := strconv.FormatInt(micros/microsPerUnit, 10)
	fraction := strings.TrimRight(fmt.Sprintf("%06d", micros%microsPerUnit), "0")
	if fraction == "" {
		return whole
	}
	return whole + "." + fraction
}
