package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/lynxbase/lynxdb/pkg/query"
)

type policyKey struct{}

func requestPolicy(r *http.Request) query.Policy {
	p, _ := r.Context().Value(policyKey{}).(query.Policy)
	return p
}

// WithRequestPolicy attaches a query.Policy to ctx so restrictRoutes enforces
// it on the request alongside any URL or body restrict parameters.
func WithRequestPolicy(ctx context.Context, p query.Policy) context.Context {
	return context.WithValue(ctx, policyKey{}, p)
}

// RequestPolicy returns the active query.Policy from r's context, or an
// inactive zero policy when none is attached.
func RequestPolicy(r *http.Request) query.Policy {
	return requestPolicy(r)
}

// Restriction-aware routes opt in. New routes cannot accidentally serve
// unrestricted metadata to a request carrying a policy.
func restrictRoutes(mux *http.ServeMux, extra map[string]struct{}) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := requestPolicy(r)
		if r.URL.RawQuery != "" {
			// URL.Query silently drops malformed pairs, including restrict.
			params, err := url.ParseQuery(r.URL.RawQuery)
			if err != nil {
				respondError(w, ErrCodeValidationError, http.StatusBadRequest, "invalid URL parameters")
				return
			}
			layers := params["restrict"]
			// A proxy can append a parameter without trusting caller-supplied
			// order. Only job routes replay a two-layer URL plus body identity.
			if len(layers) > 1 {
				_, route := mux.Handler(r)
				if len(layers) > 2 || (route != "GET /api/v1/query/jobs" && route != "GET /api/v1/query/jobs/{id}" && route != "DELETE /api/v1/query/jobs/{id}") {
					respondError(w, ErrCodeValidationError, http.StatusBadRequest, "duplicate restrict parameter")
					return
				}
			}
			for _, raw := range layers {
				p, err = narrowPolicy(p, []byte(raw))
				if err != nil {
					respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
					return
				}
			}
		}
		if p.Active() {
			_, route := mux.Handler(r)
			switch route {
			case "GET /api/v1/query", "POST /api/v1/query", "POST /api/v1/query/stream", "GET /api/v1/query/explain",
				"GET /api/v1/query/jobs", "GET /api/v1/query/jobs/{id}", "DELETE /api/v1/query/jobs/{id}",
				"GET /api/v1/fields", "GET /api/v1/fields/{name}/values", "GET /api/v1/histogram":
				r = r.WithContext(context.WithValue(r.Context(), policyKey{}, p))
			default:
				if _, ok := extra[route]; ok {
					r = r.WithContext(context.WithValue(r.Context(), policyKey{}, p))
				} else {
					respondError(w, ErrCodeValidationError, http.StatusBadRequest, "restrict is not supported on this route")
					return
				}
			}
		}
		mux.ServeHTTP(w, r)
	})
}

// strictObject decodes one flat object. Nested restriction bytes are
// decoded separately. encoding/json alone accepts duplicates and folds
// case, so a second spelling could replace the proxy's policy.
func strictObject(raw []byte, dst any) error {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return fmt.Errorf("invalid JSON")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	first, err := dec.Token()
	if err != nil || first != json.Delim('{') {
		return fmt.Errorf("expected a JSON object")
	}
	seen := map[string]bool{}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return err
		}
		name := key.(string)
		if seen[name] {
			return fmt.Errorf("duplicate field %q", name)
		}
		if strings.IndexFunc(name, func(r rune) bool { return r != '_' && (r < 'a' || r > 'z') }) >= 0 {
			return fmt.Errorf("unknown field %q", name)
		}
		seen[name] = true
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return err
		}
	}
	dec = json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(dst)
}

func narrowPolicy(p query.Policy, raw []byte) (query.Policy, error) {
	var layer struct {
		Filter json.RawMessage `json:"filter"`
		Hide   json.RawMessage `json:"hide"`
	}
	if err := strictObject(raw, &layer); err != nil {
		return query.Policy{}, fmt.Errorf("restrict: %w", err)
	}
	var filter string
	var hide []string
	if layer.Filter != nil && (json.Unmarshal(layer.Filter, &filter) != nil || filter == "") {
		return query.Policy{}, fmt.Errorf("restrict.filter must be a nonempty string")
	}
	if layer.Hide != nil && (json.Unmarshal(layer.Hide, &hide) != nil || hide == nil) {
		return query.Policy{}, fmt.Errorf("restrict.hide must be an array of field names")
	}
	return p.Narrow(filter, hide)
}

func decodeQuery(w http.ResponseWriter, r *http.Request, dst any) bool {
	raw, err := io.ReadAll(r.Body)
	if err != nil || !json.Valid(raw) {
		respondError(w, ErrCodeInvalidJSON, http.StatusBadRequest, "invalid JSON")
		return false
	}
	if err := strictObject(raw, dst); err != nil {
		respondError(w, ErrCodeValidationError, http.StatusBadRequest, err.Error())
		return false
	}
	return true
}
