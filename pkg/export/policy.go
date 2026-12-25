package export

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/objstore"
	"github.com/lynxbase/lynxdb/pkg/objstore/s3"
)

// DestinationScheme identifies the storage scheme of an export destination URI.
type DestinationScheme string

const (
	SchemeS3    DestinationScheme = "s3"
	SchemeLocal DestinationScheme = "file"
)

// ResolvedDestination is a validated, canonicalized export target.
type ResolvedDestination struct {
	Scheme     DestinationScheme
	RawURI     string
	Bucket     string // populated for SchemeS3
	Prefix     string // object prefix or single object key for SchemeS3
	LocalPath  string // canonicalized filesystem path for SchemeLocal
	SingleFile bool   // true when the URI names a concrete .parquet or .ndjson file
}

// PolicyGuard authorizes export destination URIs before any query execution or I/O.
// Core provides DefaultPolicyGuard; enterprise builds can plug in per-tenant
// destination policies and quotas.
type PolicyGuard interface {
	AuthorizeDestination(ctx context.Context, principal auth.KeyInfo, rawURI string) (ResolvedDestination, error)
}

// S3ClientFactory constructs an objstore.Store for an authorized S3 export destination.
type S3ClientFactory func(ctx context.Context, bucket, endpoint, region string, forcePathStyle, anonymous bool) (objstore.Store, error)

// DefaultPolicyGuard enforces configured S3 bucket/prefix and local path
// allowlists with default-deny semantics when both allowlists are empty.
type DefaultPolicyGuard struct {
	allowedS3    []string
	allowedLocal []string
}

// NewDefaultPolicyGuard builds a DefaultPolicyGuard from S3 bucket/prefix and
// local directory allowlists.
func NewDefaultPolicyGuard(allowedS3Buckets, allowedLocalPaths []string) *DefaultPolicyGuard {
	g := &DefaultPolicyGuard{}
	for _, p := range allowedS3Buckets {
		if p = strings.TrimSpace(p); p != "" {
			p = strings.TrimPrefix(p, "s3://")
			p = strings.TrimLeft(p, "/")
			g.allowedS3 = append(g.allowedS3, p)
		}
	}
	for _, p := range allowedLocalPaths {
		if p = strings.TrimSpace(p); p != "" {
			if abs, err := filepath.Abs(p); err == nil {
				if resolved, err := resolveCanonicalPath(abs); err == nil {
					g.allowedLocal = append(g.allowedLocal, resolved)
				} else {
					g.allowedLocal = append(g.allowedLocal, filepath.Clean(abs))
				}
			}
		}
	}
	return g
}

// AuthorizeDestination validates rawURI against the configured allowlists.
func (g *DefaultPolicyGuard) AuthorizeDestination(_ context.Context, _ auth.KeyInfo, rawURI string) (ResolvedDestination, error) {
	if len(g.allowedS3) == 0 && len(g.allowedLocal) == 0 {
		return ResolvedDestination{}, fmt.Errorf("%w: server-side export is disabled (no allowed_s3_buckets or allowed_local_paths configured)", ErrForbidden)
	}
	dst, err := ParseDestination(rawURI)
	if err != nil {
		return ResolvedDestination{}, err
	}
	switch dst.Scheme {
	case SchemeS3:
		if !g.allowS3(dst.Bucket, dst.Prefix) {
			return ResolvedDestination{}, fmt.Errorf("%w: s3 destination %q is not in allowed_s3_buckets", ErrForbidden, rawURI)
		}
		return dst, nil
	case SchemeLocal:
		if !g.allowLocal(dst.LocalPath) {
			return ResolvedDestination{}, fmt.Errorf("%w: local destination %q is not in allowed_local_paths", ErrForbidden, rawURI)
		}
		return dst, nil
	default:
		return ResolvedDestination{}, fmt.Errorf("%w: unsupported destination scheme %q", ErrForbidden, dst.Scheme)
	}
}

func (g *DefaultPolicyGuard) allowS3(bucket, prefix string) bool {
	target := bucket
	if prefix != "" {
		target = bucket + "/" + strings.TrimLeft(prefix, "/")
	}
	for _, allowed := range g.allowedS3 {
		trimmed := strings.TrimRight(allowed, "/")
		if trimmed == "*" {
			return true
		}
		if !strings.Contains(trimmed, "/") {
			if bucket == trimmed {
				return true
			}
			continue
		}
		if target == trimmed || strings.HasPrefix(target, trimmed+"/") {
			return true
		}
	}
	return false
}

func (g *DefaultPolicyGuard) allowLocal(localPath string) bool {
	for _, root := range g.allowedLocal {
		if localPath == root || strings.HasPrefix(localPath, root+string(filepath.Separator)) {
			return true
		}
		if root == string(filepath.Separator) && strings.HasPrefix(localPath, root) {
			return true
		}
	}
	return false
}

// ParseDestination parses and validates an s3://, file://, or local filesystem
// export destination URI without applying server allowlists.
func ParseDestination(rawURI string) (ResolvedDestination, error) {
	raw := strings.TrimSpace(rawURI)
	if raw == "" {
		return ResolvedDestination{}, fmt.Errorf("%w: empty destination URI", ErrInvalidSpec)
	}
	lower := strings.ToLower(raw)
	switch {
	case strings.HasPrefix(lower, "s3://"):
		return parseS3Destination(raw)
	case strings.HasPrefix(lower, "file://"):
		u, err := url.Parse(raw)
		if err != nil {
			return ResolvedDestination{}, fmt.Errorf("%w: invalid file URI %q: %v", ErrInvalidSpec, raw, err)
		}
		if u.Host != "" && !strings.EqualFold(u.Host, "localhost") {
			return ResolvedDestination{}, fmt.Errorf("%w: file URI host %q is not permitted", ErrForbidden, u.Host)
		}
		return parseLocalDestination(raw, u.Path)
	case strings.Contains(raw, "://"):
		return ResolvedDestination{}, fmt.Errorf("%w: unsupported destination URI scheme in %q", ErrForbidden, raw)
	default:
		return parseLocalDestination(raw, raw)
	}
}

func parseS3Destination(raw string) (ResolvedDestination, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return ResolvedDestination{}, fmt.Errorf("%w: invalid s3 URI %q: %v", ErrInvalidSpec, raw, err)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return ResolvedDestination{}, fmt.Errorf("%w: s3 destination %q must not contain query or fragment", ErrInvalidSpec, raw)
	}
	bucket := strings.TrimSpace(u.Host)
	if bucket == "" {
		return ResolvedDestination{}, fmt.Errorf("%w: s3 destination %q missing bucket", ErrInvalidSpec, raw)
	}
	rawPath := strings.TrimLeft(u.Path, "/")
	if hasPathTraversal(rawPath) {
		return ResolvedDestination{}, fmt.Errorf("%w: s3 destination %q contains path traversal", ErrInvalidSpec, raw)
	}
	cleaned := ""
	if rawPath != "" {
		cleaned = path.Clean(rawPath)
		if cleaned == "." || cleaned == "/" {
			cleaned = ""
		}
	}
	singleFile := !strings.HasSuffix(raw, "/") && isSingleFileExt(cleaned)
	if !singleFile && cleaned != "" && !strings.HasSuffix(cleaned, "/") {
		cleaned += "/"
	}
	// Validate via s3.ParseURI for bucket/prefix conformance.
	if _, _, err := s3.ParseURI("s3://" + bucket + "/" + strings.TrimRight(cleaned, "/")); err != nil {
		return ResolvedDestination{}, fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	return ResolvedDestination{
		Scheme:     SchemeS3,
		RawURI:     raw,
		Bucket:     bucket,
		Prefix:     cleaned,
		SingleFile: singleFile,
	}, nil
}

func parseLocalDestination(raw, localPath string) (ResolvedDestination, error) {
	if strings.TrimSpace(localPath) == "" {
		return ResolvedDestination{}, fmt.Errorf("%w: empty local destination path", ErrInvalidSpec)
	}
	if hasPathTraversal(localPath) {
		return ResolvedDestination{}, fmt.Errorf("%w: local destination %q contains path traversal", ErrInvalidSpec, raw)
	}
	abs, err := filepath.Abs(localPath)
	if err != nil {
		return ResolvedDestination{}, fmt.Errorf("%w: invalid local path %q: %v", ErrInvalidSpec, raw, err)
	}
	resolved, err := resolveCanonicalPath(abs)
	if err != nil {
		return ResolvedDestination{}, fmt.Errorf("%w: resolve local path %q: %v", ErrInvalidSpec, raw, err)
	}
	singleFile := !strings.HasSuffix(raw, "/") && !strings.HasSuffix(raw, string(filepath.Separator)) && isSingleFileExt(resolved)
	return ResolvedDestination{
		Scheme:     SchemeLocal,
		RawURI:     raw,
		LocalPath:  resolved,
		SingleFile: singleFile,
	}, nil
}

func isSingleFileExt(p string) bool {
	ext := strings.ToLower(path.Ext(p))
	return ext == ".parquet" || ext == ".ndjson" || ext == ".jsonl"
}

func hasPathTraversal(p string) bool {
	for _, seg := range strings.FieldsFunc(p, func(r rune) bool { return r == '/' || r == '\\' }) {
		if seg == ".." {
			return true
		}
	}
	return false
}

// resolveCanonicalPath resolves symlinks along the longest existing ancestor of
// absPath and appends any remaining non-existent tail components cleanly.
func resolveCanonicalPath(absPath string) (string, error) {
	cleaned := filepath.Clean(absPath)
	cur := cleaned
	var tail []string
	for {
		if _, err := os.Lstat(cur); err == nil {
			resolved, err := filepath.EvalSymlinks(cur)
			if err != nil {
				return "", err
			}
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}
