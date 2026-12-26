package rest

import (
	"encoding/json"
	"errors"
	"net/url"
	"time"
)

// queryTimeout distinguishes an omitted limit from an explicit zero.
type queryTimeout time.Duration

func (t *queryTimeout) UnmarshalJSON(raw []byte) error {
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return err
	}
	return t.parse(value)
}

func (t *queryTimeout) parse(value string) error {
	d, err := time.ParseDuration(value)
	if err != nil || d <= 0 {
		return errors.New("timeout must be a positive duration such as 500ms or 10s")
	}
	*t = queryTimeout(d)
	return nil
}

func (t *queryTimeout) fromURL(params url.Values) error {
	if !params.Has("timeout") {
		return nil
	}
	if len(params["timeout"]) != 1 {
		return errors.New("duplicate timeout parameter")
	}
	return t.parse(params.Get("timeout"))
}

// QueryRequest is the request body for POST /api/v1/query and POST /api/v1/sql.
type QueryRequest struct {
	Restrict         json.RawMessage `json:"restrict,omitempty"`
	Q                string          `json:"q"`
	Query            string          `json:"query"`          // alias for q
	Lang             string          `json:"lang,omitempty"` // ppl (default on /query), sql (default on /sql), auto
	From             string          `json:"from"`           // "-1h", "now", ISO 8601
	To               string          `json:"to"`
	Earliest         string          `json:"earliest"` // alias for from
	Latest           string          `json:"latest"`   // alias for to
	ExactTotal       bool            `json:"exact_total"`
	NoCache          bool            `json:"no_cache,omitempty"`
	Limit            int             `json:"limit"`
	Offset           int             `json:"offset"`
	Format           string          `json:"format"` // json (default)
	ArrowCompression string          `json:"arrow_compression,omitempty"`
	Timeout          queryTimeout    `json:"timeout,omitempty"`
	Wait             *float64        `json:"wait"` // nil=sync, 0=async, N=hybrid
}

func (r *QueryRequest) effectiveQuery() string {
	if r.Q != "" {
		return r.Q
	}

	return r.Query
}

func (r *QueryRequest) effectiveFrom() string {
	if r.From != "" {
		return r.From
	}

	return r.Earliest
}

func (r *QueryRequest) effectiveTo() string {
	if r.To != "" {
		return r.To
	}

	return r.Latest
}
