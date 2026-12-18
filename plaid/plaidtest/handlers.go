package plaidtest

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/code-payments/flipcash2-server/plaid"
)

// serveHTTP answers one request. Handlers run under mu.
func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()

	requestID := s.nextID("req")

	f := s.nextFailure(r.URL.Path)
	switch {
	case f == nil:
	case f.loseAnswer:
		// The request is handled below, then its connection is dropped.
		w = discardResponse{header: make(http.Header)}
		defer panic(http.ErrAbortHandler)
	case f.rawBody:
		w.WriteHeader(f.spec.status)
		_, _ = io.WriteString(w, "<html><body>upstream failure</body></html>")
		return
	default:
		writeError(w, requestID, f.spec)
		return
	}

	handler, ok := s.handlers()[r.URL.Path]
	if !ok || r.Method != http.MethodPost {
		writeError(w, requestID, mustErrorSpec("NOT_FOUND"))
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, requestID, mustErrorSpec(plaid.CodeInvalidField))
		return
	}
	var creds struct {
		ClientID string `json:"client_id"`
		Secret   string `json:"secret"`
	}
	if err := json.Unmarshal(body, &creds); err != nil {
		writeError(w, requestID, mustErrorSpec(plaid.CodeInvalidField))
		return
	}
	if creds.ClientID == "" || creds.Secret == "" {
		writeError(w, requestID, mustErrorSpec("MISSING_FIELDS"))
		return
	}
	if creds.ClientID != ClientID || creds.Secret != Secret {
		writeError(w, requestID, mustErrorSpec(plaid.CodeInvalidAPIKeys))
		return
	}

	res, spec := handler(body, requestID)
	if spec != nil {
		writeError(w, requestID, spec)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(res)
}

// handlers are the endpoints the fake serves, by path.
func (s *Server) handlers() map[string]func([]byte, string) (any, *errorSpec) {
	return map[string]func([]byte, string) (any, *errorSpec){
		"/link/token/create":          s.linkTokenCreate,
		"/item/public_token/exchange": s.publicTokenExchange,
		"/item/get":                   s.itemGet,
		"/accounts/get":               s.accountsGet,
		"/item/remove":                s.itemRemove,
		"/institutions/get_by_id":     s.institutionsGetByID,
		"/processor/token/create":     s.processorTokenCreate,

		"/webhook_verification_key/get": s.webhookVerificationKeyGet,
	}
}

// nextFailure takes the first queued failure that applies to endpoint off the
// queue; nil when none does.
func (s *Server) nextFailure(endpoint string) *failure {
	for i, f := range s.failures {
		if f.endpoint == "" || f.endpoint == endpoint {
			s.failures = append(s.failures[:i:i], s.failures[i+1:]...)
			return &f
		}
	}
	return nil
}

// discardResponse is a response nobody will read.
type discardResponse struct{ header http.Header }

func (d discardResponse) Header() http.Header         { return d.header }
func (d discardResponse) Write(b []byte) (int, error) { return len(b), nil }
func (d discardResponse) WriteHeader(int)             {}

func writeError(w http.ResponseWriter, requestID string, spec *errorSpec) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(spec.status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error_type":      spec.errorType,
		"error_code":      spec.code,
		"error_message":   "plaidtest: " + spec.code,
		"display_message": nil,
		"request_id":      requestID,
	})
}

// decodeStrict decodes body into v, refusing fields v does not name, as
// Plaid refuses fields it does not define.
func decodeStrict(body []byte, v any) *errorSpec {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return mustErrorSpec("UNKNOWN_FIELDS")
	}
	return nil
}

type credentialFields struct {
	ClientID string `json:"client_id"`
	Secret   string `json:"secret"`
}

// itemByAccessToken finds the live Item for an access token.
func (s *Server) itemByAccessToken(token string) (*item, *errorSpec) {
	if token == "" {
		return nil, mustErrorSpec("MISSING_FIELDS")
	}
	itemID, ok := s.accessTokens[token]
	if !ok {
		return nil, mustErrorSpec(plaid.CodeInvalidAccessToken)
	}
	it := s.items[itemID]
	if it.removed {
		return nil, mustErrorSpec(plaid.CodeItemNotFound)
	}
	return it, nil
}

func (s *Server) linkTokenCreate(body []byte, requestID string) (any, *errorSpec) {
	var req struct {
		credentialFields
		ClientName   string   `json:"client_name"`
		Language     string   `json:"language"`
		CountryCodes []string `json:"country_codes"`
		User         *struct {
			ClientUserID string `json:"client_user_id"`
		} `json:"user"`
		Products                    []string `json:"products"`
		RequiredIfSupportedProducts []string `json:"required_if_supported_products"`
		Webhook                     string   `json:"webhook"`
		AccessToken                 string   `json:"access_token"`
		RedirectURI                 string   `json:"redirect_uri"`
		AndroidPackageName          string   `json:"android_package_name"`
		AccountFilters              *struct {
			Depository *struct {
				AccountSubtypes []string `json:"account_subtypes"`
			} `json:"depository"`
		} `json:"account_filters"`
		Auth   map[string]any `json:"auth"`
		Update *struct {
			AccountSelectionEnabled bool `json:"account_selection_enabled"`
		} `json:"update"`
	}
	if spec := decodeStrict(body, &req); spec != nil {
		return nil, spec
	}
	if req.ClientName == "" || req.Language == "" || len(req.CountryCodes) == 0 || req.User == nil || req.User.ClientUserID == "" {
		return nil, mustErrorSpec("MISSING_FIELDS")
	}
	if len(req.ClientName) > 30 || (req.RedirectURI != "" && req.AndroidPackageName != "") {
		return nil, mustErrorSpec(plaid.CodeInvalidField)
	}

	record := LinkTokenRequest{
		ClientName:                  req.ClientName,
		Language:                    req.Language,
		CountryCodes:                req.CountryCodes,
		ClientUserID:                req.User.ClientUserID,
		Products:                    req.Products,
		RequiredIfSupportedProducts: req.RequiredIfSupportedProducts,
		Webhook:                     req.Webhook,
		RedirectURI:                 req.RedirectURI,
		AndroidPackageName:          req.AndroidPackageName,
		AccessToken:                 req.AccessToken,
		Auth:                        req.Auth,
	}
	if req.AccountFilters != nil {
		if req.AccountFilters.Depository == nil || len(req.AccountFilters.Depository.AccountSubtypes) == 0 {
			return nil, mustErrorSpec(plaid.CodeInvalidField)
		}
		record.AccountSubtypes = req.AccountFilters.Depository.AccountSubtypes
	}
	if req.Update != nil {
		record.AccountSelectionEnabled = req.Update.AccountSelectionEnabled
	}

	lifetime := NewLinkTokenLifetime
	if req.AccessToken != "" {
		it, spec := s.itemByAccessToken(req.AccessToken)
		if spec != nil {
			return nil, spec
		}
		if len(req.Products) > 0 || req.Auth != nil {
			return nil, mustErrorSpec(plaid.CodeInvalidField)
		}
		if req.AccountFilters != nil && !record.AccountSelectionEnabled {
			return nil, mustErrorSpec(plaid.CodeInvalidField)
		}
		record.ItemID = it.id
		lifetime = UpdateLinkTokenLifetime
	} else {
		if len(req.Products) == 0 {
			return nil, mustErrorSpec("MISSING_FIELDS")
		}
		if req.Auth["database_insights_enabled"] == true {
			return nil, mustErrorSpec(plaid.CodeInvalidField)
		}
		if reroute, ok := req.Auth["reroute_to_credentials"]; ok && reroute != "OFF" && req.Auth["same_day_microdeposits_enabled"] != true {
			return nil, mustErrorSpec(plaid.CodeInvalidField)
		}
		if req.Update != nil {
			return nil, mustErrorSpec(plaid.CodeInvalidField)
		}
	}

	record.LinkToken = s.nextID("link-sandbox")
	record.Expiration = s.now().Add(lifetime).UTC().Truncate(time.Second)
	s.linkTokens = append(s.linkTokens, record)

	return map[string]any{
		"link_token": record.LinkToken,
		"expiration": record.Expiration.Format(time.RFC3339),
		"request_id": requestID,
	}, nil
}

func (s *Server) publicTokenExchange(body []byte, requestID string) (any, *errorSpec) {
	var req struct {
		credentialFields
		PublicToken string `json:"public_token"`
	}
	if spec := decodeStrict(body, &req); spec != nil {
		return nil, spec
	}
	if req.PublicToken == "" {
		return nil, mustErrorSpec("MISSING_FIELDS")
	}
	pt, ok := s.publicTokens[req.PublicToken]
	if !ok || !s.now().Before(pt.expires) {
		return nil, mustErrorSpec(plaid.CodeInvalidPublicToken)
	}
	it := s.items[pt.itemID]
	if it.removed {
		return nil, mustErrorSpec(plaid.CodeInvalidPublicToken)
	}
	if it.accessToken == "" {
		it.accessToken = s.nextID("access-sandbox")
		s.accessTokens[it.accessToken] = it.id
	}

	return map[string]any{
		"access_token": it.accessToken,
		"item_id":      it.id,
		"request_id":   requestID,
	}, nil
}

func (s *Server) itemGet(body []byte, requestID string) (any, *errorSpec) {
	var req struct {
		credentialFields
		AccessToken string `json:"access_token"`
	}
	if spec := decodeStrict(body, &req); spec != nil {
		return nil, spec
	}
	it, spec := s.itemByAccessToken(req.AccessToken)
	if spec != nil {
		return nil, spec
	}
	item := s.itemJSON(it)
	if !it.noCreatedAt {
		item["created_at"] = it.createdAt.Format(time.RFC3339)
	}
	return map[string]any{
		"item":       item,
		"status":     map[string]any{"last_webhook": nil},
		"request_id": requestID,
	}, nil
}

func (s *Server) accountsGet(body []byte, requestID string) (any, *errorSpec) {
	var req struct {
		credentialFields
		AccessToken string `json:"access_token"`
	}
	if spec := decodeStrict(body, &req); spec != nil {
		return nil, spec
	}
	it, spec := s.itemByAccessToken(req.AccessToken)
	if spec != nil {
		return nil, spec
	}
	if it.err != nil {
		return nil, it.err
	}
	if len(it.accounts) == 0 {
		return nil, mustErrorSpec(plaid.CodeNoAccounts)
	}
	accounts := make([]any, 0, len(it.accounts))
	for _, a := range it.accounts {
		accounts = append(accounts, accountJSON(a))
	}
	return map[string]any{
		"accounts":   accounts,
		"item":       s.itemJSON(it),
		"request_id": requestID,
	}, nil
}

func (s *Server) itemRemove(body []byte, requestID string) (any, *errorSpec) {
	var req struct {
		credentialFields
		AccessToken string `json:"access_token"`
		ReasonCode  string `json:"reason_code"`
		ReasonNote  string `json:"reason_note"`
	}
	if spec := decodeStrict(body, &req); spec != nil {
		return nil, spec
	}
	it, spec := s.itemByAccessToken(req.AccessToken)
	if spec != nil {
		return nil, spec
	}
	s.removeItem(it)
	return map[string]any{"request_id": requestID}, nil
}

func (s *Server) institutionsGetByID(body []byte, requestID string) (any, *errorSpec) {
	var req struct {
		credentialFields
		InstitutionID string   `json:"institution_id"`
		CountryCodes  []string `json:"country_codes"`
	}
	if spec := decodeStrict(body, &req); spec != nil {
		return nil, spec
	}
	if req.InstitutionID == "" || len(req.CountryCodes) == 0 {
		return nil, mustErrorSpec("MISSING_FIELDS")
	}
	inst, ok := s.institutions[req.InstitutionID]
	if !ok {
		return nil, mustErrorSpec(plaid.CodeInvalidInstitution)
	}
	if !slices.Contains(req.CountryCodes, inst.country) && inst.country != "CA" {
		return nil, mustErrorSpec(plaid.CodeInvalidField)
	}
	return map[string]any{
		"institution": map[string]any{
			"institution_id": req.InstitutionID,
			"name":           inst.name,
			"products":       []string{plaid.ProductAuth, plaid.ProductIdentity},
			"country_codes":  []string{inst.country},
			"oauth":          inst.tan,
		},
		"request_id": requestID,
	}, nil
}

func (s *Server) processorTokenCreate(body []byte, requestID string) (any, *errorSpec) {
	var req struct {
		credentialFields
		AccessToken string `json:"access_token"`
		AccountID   string `json:"account_id"`
		Processor   string `json:"processor"`
	}
	if spec := decodeStrict(body, &req); spec != nil {
		return nil, spec
	}
	if req.AccountID == "" || req.Processor == "" {
		return nil, mustErrorSpec("MISSING_FIELDS")
	}
	it, spec := s.itemByAccessToken(req.AccessToken)
	if spec != nil {
		return nil, spec
	}
	if it.err != nil {
		return nil, it.err
	}
	eligible := false
	for _, a := range it.accounts {
		if a.id == req.AccountID {
			eligible = a.canMoveMoney()
		}
	}
	if !eligible {
		return nil, mustErrorSpec(plaid.CodeInvalidAccountID)
	}
	for _, p := range s.processorTokens {
		if p.ItemID == it.id && p.AccountID == req.AccountID && p.Processor == req.Processor {
			return map[string]any{"processor_token": p.Token, "request_id": requestID}, nil
		}
	}
	token := s.nextID("processor-sandbox")
	s.processorTokens[token] = ProcessorToken{Token: token, ItemID: it.id, AccountID: req.AccountID, Processor: req.Processor}
	return map[string]any{"processor_token": token, "request_id": requestID}, nil
}

func (s *Server) itemJSON(it *item) map[string]any {
	var itemErr any
	if it.err != nil {
		itemErr = map[string]any{
			"error_type":        it.err.errorType,
			"error_code":        it.err.code,
			"error_code_reason": nil,
			"error_message":     "plaidtest: " + it.err.code,
			"display_message":   nil,
		}
	}
	var consent any
	if it.consentExpiration != nil {
		consent = it.consentExpiration.Format(time.RFC3339)
	}
	institutionID, institutionName := it.institutionID, s.institutions[it.institutionID].name
	if it.noInstitution {
		institutionID, institutionName = "", ""
	}
	return map[string]any{
		"item_id":                 it.id,
		"institution_id":          nilIfEmpty(institutionID),
		"institution_name":        nilIfEmpty(institutionName),
		"webhook":                 it.webhook,
		"auth_method":             nilIfEmpty(it.authMethod),
		"error":                   itemErr,
		"available_products":      []string{},
		"billed_products":         []string{plaid.ProductAuth, plaid.ProductIdentity},
		"products":                []string{plaid.ProductAuth, plaid.ProductIdentity},
		"consented_products":      []string{plaid.ProductAuth, plaid.ProductIdentity},
		"consent_expiration_time": consent,
		"update_type":             "background",
	}
}

// canMoveMoney reports whether Plaid gives a processor token for the account:
// the depository subtypes the Sandbox gave one for, unless it is NotPayable.
func (a *account) canMoveMoney() bool {
	if a.accountType != plaid.AccountTypeDepository || a.notPayable {
		return false
	}
	switch a.subtype {
	case plaid.AccountSubtypeChecking, plaid.AccountSubtypeSavings, "money market", "hsa", "cash management":
		return true
	}
	return false
}

func accountJSON(a *account) map[string]any {
	out := map[string]any{
		"account_id": a.id,
		"balances": map[string]any{
			"available":         nil,
			"current":           100,
			"iso_currency_code": a.currency,
		},
		"mask":          a.mask,
		"name":          a.name,
		"official_name": nilIfEmpty(a.officialName),
		"type":          a.accountType,
		"subtype":       a.subtype,
	}
	if a.persistentID != "" {
		out["persistent_account_id"] = a.persistentID
	}
	if a.verificationStatus != "" {
		out["verification_status"] = a.verificationStatus
	}
	return out
}

func nilIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
