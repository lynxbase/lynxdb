package auth

import (
	"context"
)

// Context keys for auth values stored in request context.
type (
	contextKey   struct{}
	principalKey struct{}
)

// WithPrincipal returns a new context carrying the authenticated principal.
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFromContext extracts the authenticated principal from ctx.
// If only a legacy KeyInfo was attached via WithKeyInfo, it synthesizes a
// Principal view for backward compatibility. Returns nil when unauthenticated.
func PrincipalFromContext(ctx context.Context) *Principal {
	if p, _ := ctx.Value(principalKey{}).(*Principal); p != nil {
		return p
	}
	return principalFromLegacyKeyInfo(ctx)
}

//go:noinline
func principalFromLegacyKeyInfo(ctx context.Context) *Principal {
	if info, _ := ctx.Value(contextKey{}).(*KeyInfo); info != nil {
		return &Principal{
			ID:      info.ID,
			Subject: info.Name,
			Scopes:  []Scope{info.Scope},
			Indexes: info.Indexes,
			IsRoot:  info.IsRoot,
		}
	}
	return nil
}

// WithKeyInfo returns a new context carrying the authenticated key info.
func WithKeyInfo(ctx context.Context, info *KeyInfo) context.Context {
	return context.WithValue(ctx, contextKey{}, info)
}

// KeyInfoFromContext extracts the authenticated key info from ctx.
// Falls back to the Principal attached via WithPrincipal when WithKeyInfo was
// not called directly. Returns nil if the request was not authenticated.
func KeyInfoFromContext(ctx context.Context) *KeyInfo {
	if v, _ := ctx.Value(contextKey{}).(*KeyInfo); v != nil {
		return v
	}
	if p, _ := ctx.Value(principalKey{}).(*Principal); p != nil {
		return p.KeyInfo()
	}
	return nil
}

// IsRoot reports whether the request context carries a root identity.
func IsRoot(ctx context.Context) bool {
	if p, _ := ctx.Value(principalKey{}).(*Principal); p != nil {
		return p.IsRoot
	}
	info, _ := ctx.Value(contextKey{}).(*KeyInfo)
	return info != nil && info.IsRoot
}
