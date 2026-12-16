package ir

import (
	"fmt"
	"strings"
	"unicode"
)

// HiddenFields names subtrees and trailing-star prefixes removed from an event.
type HiddenFields []string

// Validate rejects ambiguous patterns and attempts to remove the event clock.
func (h HiddenFields) Validate() error {
	for _, pattern := range h {
		base, wildcard := strings.CutSuffix(pattern, "*")
		if wildcard {
			base = strings.TrimSuffix(base, ".")
		}
		if base == "" || strings.HasPrefix(base, ".") || strings.HasSuffix(base, ".") ||
			strings.Contains(base, "..") || strings.ContainsAny(base, "*?[]") ||
			strings.IndexFunc(base, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
			return fmt.Errorf("invalid hide pattern %q", pattern)
		}
	}
	if h.Hides(TimeColumn) {
		return fmt.Errorf("cannot hide %s", TimeColumn)
	}
	return nil
}

// Hides includes descendants of an exact name.
func (h HiddenFields) Hides(path string) bool {
	for _, p := range h {
		if prefix, ok := strings.CutSuffix(p, "*"); ok {
			if strings.HasPrefix(path, prefix) {
				return true
			}
		} else if path == p || len(path) > len(p) && path[len(p)] == '.' && strings.HasPrefix(path, p) {
			return true
		}
	}
	return false
}

// Partial reports whether a member below path may need removal.
func (h HiddenFields) Partial(path string) bool {
	for _, p := range h {
		if len(p) > len(path) && p[len(path)] == '.' && strings.HasPrefix(p, path) {
			return true
		}
	}
	return false
}

// Hide ends a restriction layer. Even an empty list separates its filter
// from later predicates, which may only see the surviving events.
type Hide struct {
	Input  Node
	Fields HiddenFields
}

func (h *Hide) Inputs() []Node            { return []Node{h.Input} }
func (h *Hide) input() Node               { return h.Input }
func (h *Hide) WithInputs(in []Node) Node { return &Hide{Input: one(in, "Hide"), Fields: h.Fields} }
func (*Hide) isNode()                     {}
func (h *Hide) Schema() Schema            { return h.Input.Schema() }
func (h *Hide) Label() string             { return "Hide(" + strings.Join(h.Fields, ", ") + ")" }
