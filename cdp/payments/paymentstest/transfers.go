package paymentstest

import (
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/code-payments/flipcash2-server/cdp/payments"
)

const (
	quoteLifetime = 15 * time.Minute

	// Amounts are held in millionths, the most precise either asset goes.
	microsPerUnit = 1_000_000
	microsPerCent = microsPerUnit / 100
)

// assetDecimals are the assets a withdrawal can be made from.
var assetDecimals = map[payments.Asset]int{
	payments.AssetUSD:  2,
	payments.AssetUSDC: 6,
}

type account struct {
	customerID string
	balances   map[payments.Asset]int64
}

type fee struct {
	feeType string
	micros  int64
	asset   string
}

type transfer struct {
	id              string
	status          payments.TransferStatus
	accountID       string
	sourceAsset     payments.Asset
	paymentMethodID string
	sourceMicros    int64
	targetMicros    int64
	fees            []fee
	// estimated is whether it was quoted with an estimate in place of final
	// values.
	estimated bool
	// expired tells a quote that ran out from one that failed executing.
	expired bool

	createdAt   time.Time
	updatedAt   time.Time
	expiresAt   time.Time
	executedAt  time.Time
	completedAt time.Time

	failureCode payments.FailureCode
}

// RegisterAccount makes a customer's Coinbase account exist, holding
// balances, and returns its ID.
func (s *Server) RegisterAccount(customerID string, balances map[payments.Asset]string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nextAccount++
	id := numberedID("account", s.nextAccount)
	a := &account{customerID: customerID, balances: make(map[payments.Asset]int64)}
	for asset, balance := range balances {
		a.balances[asset] = mustParseMicros(balance)
	}
	s.accounts[id] = a
	return id
}

// SetBalance sets what an account holds of an asset.
func (s *Server) SetBalance(accountID string, asset payments.Asset, balance string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.accounts[accountID].balances[asset] = mustParseMicros(balance)
}

// Balance is what an account holds of an asset, without trailing zeros.
func (s *Server) Balance(accountID string, asset payments.Asset) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return formatMicros(s.accounts[accountID].balances[asset])
}

// SetFees sets the fees of every transfer created from now on.
func (s *Server) SetFees(fees ...payments.Fee) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fees = nil
	for _, f := range fees {
		s.fees = append(s.fees, fee{feeType: string(f.Type), micros: mustParseMicros(f.Amount), asset: string(f.Asset)})
	}
}

// SetEstimateQuotes sets whether transfers created from now on are priced
// with an estimate, as Coinbase prices one whose values it cannot guarantee:
// the target amount, exchange rate and fees are in the estimate alone until
// the transfer completes.
func (s *Server) SetEstimateQuotes(estimate bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.estimateQuotes = estimate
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
	t.status = payments.TransferStatusCompleted
	t.completedAt = s.now()
	t.updatedAt = t.completedAt
	return true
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
	s.accounts[t.accountID].balances[t.sourceAsset] += t.sourceMicros
	s.fail(t, code)
	return true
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

// The request as it arrives on the wire (see wireCreatePaymentMethod).
type wireCreateTransfer struct {
	Source *struct {
		AccountID *string `json:"accountId"`
		Asset     *string `json:"asset"`
	} `json:"source"`
	Target *struct {
		PaymentMethodID *string `json:"paymentMethodId"`
		Asset           *string `json:"asset"`
	} `json:"target"`
	Amount     *string `json:"amount"`
	Asset      *string `json:"asset"`
	AmountType *string `json:"amountType"`
	Execute    *bool   `json:"execute"`
	Compliance *struct {
		RequesterIPAddress *string `json:"requesterIpAddress"`
	} `json:"compliance"`
}

func (s *Server) createTransfer(body []byte) response {
	refuse := func(errorType, message string) response {
		return s.api.Error(http.StatusBadRequest, errorType, message)
	}

	var req wireCreateTransfer
	if !decodeStrict(body, &req) || req.Source == nil || req.Target == nil || req.Execute == nil ||
		absent(req.Source.AccountID, req.Source.Asset, req.Target.PaymentMethodID, req.Target.Asset, req.Amount, req.Asset) ||
		!accountIDPattern.MatchString(*req.Source.AccountID) || !paymentMethodIDPattern.MatchString(*req.Target.PaymentMethodID) {
		return s.invalidRequest("Invalid request. Please check the request body and parameters.")
	}
	if req.Compliance == nil || absent(req.Compliance.RequesterIPAddress) {
		return s.invalidRequest("compliance.requesterIpAddress is required.")
	}
	if _, err := netip.ParseAddr(*req.Compliance.RequesterIPAddress); err != nil {
		return s.invalidRequest(fmt.Sprintf("compliance.requesterIpAddress: %q is not a valid ip address", *req.Compliance.RequesterIPAddress))
	}
	amountType, amountAsset := "source", *req.Source.Asset
	if req.AmountType != nil {
		amountType = *req.AmountType
	}
	switch amountType {
	case "source":
	case "target":
		amountAsset = *req.Target.Asset
	default:
		return s.invalidRequest(`amountType: value is not one of the allowed values ["source","target"]`)
	}
	if *req.Asset != amountAsset {
		return refuse("asset_mismatch", fmt.Sprintf("asset must match the asset of the %s.", amountType))
	}
	sourceAsset := payments.Asset(*req.Source.Asset)
	if _, ok := assetDecimals[sourceAsset]; !ok {
		return refuse("source_asset_not_supported", "The source asset is not supported.")
	}
	if *req.Target.Asset != "usd" {
		return refuse("target_asset_not_supported", "The target asset is not supported.")
	}
	if _, ok := s.accounts[*req.Source.AccountID]; !ok {
		return refuse("source_account_not_found", "The source account does not exist.")
	}

	amount, decimals, ok := parseMicros(*req.Amount)
	if !ok || decimals > assetDecimals[payments.Asset(amountAsset)] || amount < microsPerUnit {
		return refuse("transfer_amount_invalid", "The transfer amount is invalid.")
	}
	var fees int64
	for _, f := range s.fees {
		fees += f.micros
	}
	sourceMicros, targetMicros := amount, amount-fees
	if amountType == "target" {
		sourceMicros, targetMicros = amount+fees, amount
	}
	targetMicros -= targetMicros % microsPerCent
	if targetMicros <= 0 {
		return refuse("transfer_amount_invalid", "The transfer amount does not cover its fees.")
	}

	now := s.now()
	t := &transfer{
		id:              numberedID("transfer", len(s.transfers)+1),
		status:          payments.TransferStatusQuoted,
		accountID:       *req.Source.AccountID,
		sourceAsset:     sourceAsset,
		paymentMethodID: *req.Target.PaymentMethodID,
		sourceMicros:    sourceMicros,
		targetMicros:    targetMicros,
		fees:            s.fees,
		estimated:       s.estimateQuotes,
		createdAt:       now,
		updatedAt:       now,
		expiresAt:       now.Add(quoteLifetime),
	}
	if refusal := s.checkTransfer(t); refusal != nil {
		return *refusal
	}
	s.transfers = append(s.transfers, t)
	if *req.Execute {
		s.execute(t)
	}
	return jsonResponse(http.StatusOK, t.toWire())
}

// checkTransfer refuses a transfer that cannot be executed as things stand.
func (s *Server) checkTransfer(t *transfer) *response {
	a := s.accounts[t.accountID]
	if m := s.findPaymentMethod(t.paymentMethodID); m == nil || m.customerID != a.customerID || !m.active {
		r := s.invalidRequest("The payment method cannot be used for this transfer.")
		return &r
	}
	if a.balances[t.sourceAsset] < t.sourceMicros {
		r := s.api.Error(http.StatusBadRequest, "insufficient_balance", "The source account does not have enough funds to complete the transfer.")
		return &r
	}
	return nil
}

func (s *Server) execute(t *transfer) {
	s.accounts[t.accountID].balances[t.sourceAsset] -= t.sourceMicros
	t.status = payments.TransferStatusProcessing
	t.executedAt = s.now()
	t.updatedAt = t.executedAt
}

func (s *Server) executeTransfer(id string, body []byte) response {
	if len(body) > 0 {
		return s.invalidRequest("This request takes no body.")
	}
	t := s.findTransfer(id)
	if t == nil {
		return s.transferNotFound()
	}
	if t.expired {
		return s.api.Error(http.StatusBadRequest, "transfer_quote_expired", "The transfer quote has expired.")
	}
	if t.status != payments.TransferStatusQuoted {
		return s.invalidRequest("The transfer has already been executed.")
	}
	if refusal := s.checkTransfer(t); refusal != nil {
		return *refusal
	}
	s.execute(t)
	return jsonResponse(http.StatusOK, t.toWire())
}

func (s *Server) transferNotFound() response {
	return s.api.Error(http.StatusNotFound, "not_found", "Transfer not found.")
}

func (s *Server) getTransfer(id string) response {
	t := s.findTransfer(id)
	if t == nil {
		return s.transferNotFound()
	}
	return jsonResponse(http.StatusOK, t.toWire())
}

func (s *Server) listTransfers(query url.Values) response {
	pageSize, after, problem := parseList(query, "sourceAccountId", "status")
	if problem != "" {
		return s.invalidRequest(problem)
	}
	accountID, status := query.Get("sourceAccountId"), query.Get("status")
	if accountID != "" && !accountIDPattern.MatchString(accountID) {
		return s.invalidRequest("Invalid query parameters.")
	}
	switch payments.TransferStatus(status) {
	case "", payments.TransferStatusQuoted, payments.TransferStatusProcessing, payments.TransferStatusCompleted, payments.TransferStatusFailed:
	default:
		return s.invalidRequest("Invalid query parameters.")
	}
	var matching []*transfer
	for _, t := range s.transfers {
		if (accountID == "" || t.accountID == accountID) && (status == "" || string(t.status) == status) {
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
	ExchangeRate map[string]string    `json:"exchangeRate,omitempty"`
	Fees         *[]map[string]string `json:"fees,omitempty"`
}

type wireEstimate struct {
	wirePricing
	EstimatedAt string `json:"estimatedAt"`
}

type wireTransfer struct {
	TransferID   string            `json:"transferId"`
	Status       string            `json:"status"`
	Source       map[string]string `json:"source"`
	Target       map[string]string `json:"target"`
	SourceAmount string            `json:"sourceAmount"`
	SourceAsset  string            `json:"sourceAsset"`
	wirePricing
	Estimate       *wireEstimate     `json:"estimate,omitempty"`
	ExpiresAt      string            `json:"expiresAt,omitempty"`
	ExecutedAt     string            `json:"executedAt,omitempty"`
	CompletedAt    string            `json:"completedAt,omitempty"`
	CreatedAt      string            `json:"createdAt"`
	UpdatedAt      string            `json:"updatedAt"`
	FailureReason  string            `json:"failureReason,omitempty"`
	FailureDetails map[string]string `json:"failureDetails,omitempty"`
}

func (t *transfer) toWire() wireTransfer {
	stamp := func(at time.Time) string {
		if at.IsZero() {
			return ""
		}
		return at.UTC().Format(timestampLayout)
	}
	w := wireTransfer{
		TransferID:   t.id,
		Status:       string(t.status),
		Source:       map[string]string{"accountId": t.accountID, "asset": string(t.sourceAsset)},
		Target:       map[string]string{"paymentMethodId": t.paymentMethodID, "asset": "usd"},
		SourceAmount: formatMicros(t.sourceMicros),
		SourceAsset:  string(t.sourceAsset),
		ExecutedAt:   stamp(t.executedAt),
		CompletedAt:  stamp(t.completedAt),
		CreatedAt:    stamp(t.createdAt),
		UpdatedAt:    stamp(t.updatedAt),
	}

	fees := []map[string]string{}
	for _, f := range t.fees {
		fees = append(fees, map[string]string{"type": f.feeType, "amount": formatMicros(f.micros), "asset": f.asset})
	}
	pricing := wirePricing{TargetAmount: formatMicros(t.targetMicros), TargetAsset: "usd", Fees: &fees}
	if t.sourceAsset != payments.AssetUSD {
		pricing.ExchangeRate = map[string]string{"sourceAsset": string(t.sourceAsset), "targetAsset": "usd", "rate": "1"}
	}
	if t.estimated {
		w.Estimate = &wireEstimate{wirePricing: pricing, EstimatedAt: stamp(t.createdAt)}
	}
	if !t.estimated || t.status == payments.TransferStatusCompleted {
		w.wirePricing = pricing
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
