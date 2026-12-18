package plaid

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// Sandbox calls Plaid's Sandbox-only endpoints, and those only a test has a
// use for. NewSandbox refuses a Client for Production, which would answer the
// former SANDBOX_ONLY anyway.
type Sandbox struct {
	c *Client
}

// NewSandbox returns the Sandbox endpoints for c.
func NewSandbox(c *Client) (*Sandbox, error) {
	if c.baseURL.String() == ProductionBaseURL {
		return nil, fmt.Errorf("%w: sandbox endpoints on a production client", ErrInvalidArgument)
	}
	return &Sandbox{c: c}, nil
}

const (
	pathSandboxPublicTokenCreate = "/sandbox/public_token/create"
	pathSandboxItemResetLogin    = "/sandbox/item/reset_login"
	pathSandboxItemFireWebhook   = "/sandbox/item/fire_webhook"
	pathLinkTokenGet             = "/link/token/get"
)

// SandboxUser is one of the Sandbox's test users, by the credentials it signs
// in to a bank with. The zero value is the default one (user_good), who shares
// the same 14 accounts of every type at every bank.
type SandboxUser struct {
	Username string
	Password string
}

// SandboxLimitedPurposeChecking is a user, at ins_138395 only, with a "limited
// purpose checking" account and a credit card, neither of which Flipcash links.
var SandboxLimitedPurposeChecking = SandboxUser{Username: "user_limited_purpose_checking", Password: "pass_good"}

// SandboxAccount is an account of a custom user.
type SandboxAccount struct {
	Type    AccountType
	Subtype string
	// Currency is an ISO 4217 code.
	Currency string
	// Plaid makes up a name and an official name where these are empty.
	Name         string
	OfficialName string
	Mask         string
}

// CustomSandboxUser is a user who shares exactly accounts, at most 10 of them.
// Plaid may give them back in another order.
func CustomSandboxUser(accounts ...SandboxAccount) (SandboxUser, error) {
	type meta struct {
		Name         string `json:"name,omitempty"`
		OfficialName string `json:"official_name,omitempty"`
		Mask         string `json:"mask,omitempty"`
	}
	type account struct {
		Type            AccountType `json:"type"`
		Subtype         string      `json:"subtype"`
		Currency        string      `json:"currency,omitempty"`
		StartingBalance int         `json:"starting_balance"`
		Meta            meta        `json:"meta"`
	}
	config := struct {
		OverrideAccounts []account `json:"override_accounts"`
	}{}
	for _, a := range accounts {
		config.OverrideAccounts = append(config.OverrideAccounts, account{
			Type:            a.Type,
			Subtype:         a.Subtype,
			Currency:        a.Currency,
			StartingBalance: 100,
			Meta:            meta{Name: a.Name, OfficialName: a.OfficialName, Mask: a.Mask},
		})
	}
	password, err := json.Marshal(config)
	if err != nil {
		return SandboxUser{}, fmt.Errorf("%w: custom user could not be encoded", ErrInvalidArgument)
	}
	return SandboxUser{Username: "user_custom", Password: string(password)}, nil
}

type sandboxPublicTokenCreateRequest struct {
	credentials
	InstitutionID   string                                  `json:"institution_id"`
	InitialProducts []string                                `json:"initial_products"`
	Options         *sandboxPublicTokenCreateRequestOptions `json:"options,omitempty"`
}

type sandboxPublicTokenCreateRequestOptions struct {
	OverrideUsername string `json:"override_username,omitempty"`
	OverridePassword string `json:"override_password,omitempty"`
	Webhook          string `json:"webhook,omitempty"`
}

type sandboxPublicTokenCreateResponse struct {
	PublicToken string `json:"public_token"`
	RequestID   string `json:"request_id"`
}

type sandboxFireWebhookRequest struct {
	credentials
	AccessToken string `json:"access_token"`
	WebhookType string `json:"webhook_type"`
	WebhookCode string `json:"webhook_code"`
}

// CreatePublicToken creates a Sandbox Item at institutionID for Plaid's
// default test user (user_good), with the products Link would give it there (see
// the Link policy), skipping Link, and returns its public token.
func (s *Sandbox) CreatePublicToken(ctx context.Context, institutionID string) (string, error) {
	return s.CreatePublicTokenAs(ctx, institutionID, SandboxUser{}, "")
}

// CreatePublicTokenAs is CreatePublicToken for another test user, and an Item
// that has its webhooks sent to webhook; empty for none.
func (s *Sandbox) CreatePublicTokenAs(ctx context.Context, institutionID string, user SandboxUser, webhook string) (string, error) {
	if err := requireNonEmpty("institution id", institutionID); err != nil {
		return "", err
	}
	var res sandboxPublicTokenCreateResponse
	req := sandboxPublicTokenCreateRequest{
		credentials:     s.c.credentials(),
		InstitutionID:   institutionID,
		InitialProducts: slices.Concat(linkProducts, linkRequiredIfSupportedProducts),
	}
	options := sandboxPublicTokenCreateRequestOptions{OverrideUsername: user.Username, OverridePassword: user.Password, Webhook: webhook}
	if options != (sandboxPublicTokenCreateRequestOptions{}) {
		req.Options = &options
	}
	err := s.c.do(ctx, pathSandboxPublicTokenCreate, req, &res)
	if IsCode(err, CodeProductsNotSupported) {
		// The endpoint has no products that are required only if supported.
		req.InitialProducts = linkProducts
		err = s.c.do(ctx, pathSandboxPublicTokenCreate, req, &res)
	}
	if err != nil {
		return "", err
	}
	if res.PublicToken == "" {
		return "", fmt.Errorf("%w: %s returned no public token (request id %s)", ErrMalformedResponse, pathSandboxPublicTokenCreate, res.RequestID)
	}
	return res.PublicToken, nil
}

// ResetLogin puts a Sandbox Item into ITEM_LOGIN_REQUIRED.
func (s *Sandbox) ResetLogin(ctx context.Context, accessToken string) error {
	if err := requireNonEmpty("access token", accessToken); err != nil {
		return err
	}
	req := accessTokenRequest{credentials: s.c.credentials(), AccessToken: accessToken}
	return s.c.do(ctx, pathSandboxItemResetLogin, req, nil)
}

// FireWebhook has Plaid send a webhook of a Sandbox Item to the Item's webhook
// URL. It changes nothing about the Item, whatever the webhook says. Plaid
// fires only some: not WebhookCodeError, which ResetLogin has it send.
func (s *Sandbox) FireWebhook(ctx context.Context, accessToken, webhookType, webhookCode string) error {
	if err := requireNonEmpty("access token", accessToken); err != nil {
		return err
	}
	if err := requireNonEmpty("webhook type", webhookType); err != nil {
		return err
	}
	if err := requireNonEmpty("webhook code", webhookCode); err != nil {
		return err
	}
	req := sandboxFireWebhookRequest{credentials: s.c.credentials(), AccessToken: accessToken, WebhookType: webhookType, WebhookCode: webhookCode}
	return s.c.do(ctx, pathSandboxItemFireWebhook, req, nil)
}

// LinkTokenDetails is what Plaid holds of a link token it issued.
type LinkTokenDetails struct {
	LinkToken  string    `json:"link_token"`
	Expiration time.Time `json:"expiration"`
	Metadata   struct {
		ClientName      string   `json:"client_name"`
		InitialProducts []string `json:"initial_products"`
		CountryCodes    []string `json:"country_codes"`
		Language        string   `json:"language"`
		RedirectURI     string   `json:"redirect_uri"`
		AccountFilters  struct {
			Depository struct {
				AccountSubtypes []string `json:"account_subtypes"`
			} `json:"depository"`
		} `json:"account_filters"`
	} `json:"metadata"`
}

// GetLinkToken reads back a link token.
func (s *Sandbox) GetLinkToken(ctx context.Context, linkToken string) (*LinkTokenDetails, error) {
	if err := requireNonEmpty("link token", linkToken); err != nil {
		return nil, err
	}
	var res LinkTokenDetails
	req := linkTokenGetRequest{credentials: s.c.credentials(), LinkToken: linkToken}
	if err := s.c.do(ctx, pathLinkTokenGet, req, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

type linkTokenGetRequest struct {
	credentials
	LinkToken string `json:"link_token"`
}
