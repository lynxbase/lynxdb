package splunkhec

import (
	"context"
	"errors"
	"net/http"
	"strings"
)

var (
	ErrMissingToken   = errors.New("splunk token is required")
	ErrInvalidToken   = errors.New("splunk token is invalid")
	ErrForbidden      = errors.New("splunk token may not send events")
	ErrForbiddenIndex = errors.New("splunk token may not write to index")
)

// AuthConfig checks the Authorization: Splunk <token> header of requests.
type AuthConfig struct {
	// Check decides whether a token may send events and returns nil,
	// ErrInvalidToken or ErrForbidden. A nil Check accepts every request unless
	// Authenticate is configured.
	Check func(token string) error
	// Authenticate verifies the Splunk token and returns an enriched request
	// context (carrying auth.Principal) or ErrInvalidToken / ErrForbidden.
	// Takes precedence over Check when set.
	Authenticate func(r *http.Request, token string) (context.Context, error)
	// AuthorizeIndex optionally checks whether the authenticated request context
	// may write to the resolved destination index before reading or appending events.
	AuthorizeIndex func(ctx context.Context, index string) bool
}

func (a AuthConfig) Authorize(r *http.Request) error {
	_, err := a.AuthorizeRequest(r)
	return err
}

// AuthorizeRequest authenticates r and returns an updated request carrying any
// context values attached by Authenticate.
func (a AuthConfig) AuthorizeRequest(r *http.Request) (*http.Request, error) {
	if a.Authenticate == nil && a.Check == nil {
		return r, nil
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Splunk ")
	token = strings.TrimSpace(token)
	if !ok || token == "" {
		return r, ErrMissingToken
	}
	if a.Authenticate != nil {
		ctx, err := a.Authenticate(r, token)
		if err != nil {
			return r, err
		}
		if ctx != nil && ctx != r.Context() {
			r = r.WithContext(ctx)
		}
		return r, nil
	}
	return r, a.Check(token)
}
