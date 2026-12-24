package load

import (
	"context"
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/auth"
	"github.com/lynxbase/lynxdb/pkg/config"
)

// DefaultPolicyGuard enforces config.LoadConfig allowlists with default-deny
// semantics: when all allowlists are empty, every load source is rejected with
// ErrForbidden before touching disk or network.
type DefaultPolicyGuard struct {
	allowedS3    []string
	allowedLocal []string
	allowedHTTP  []*url.URL
}

// NewDefaultPolicyGuard builds a DefaultPolicyGuard from cfg, canonicalizing
// local root paths via filepath.EvalSymlinks where they already exist.
func NewDefaultPolicyGuard(cfg config.LoadConfig) *DefaultPolicyGuard {
	g := &DefaultPolicyGuard{}
	for _, p := range cfg.AllowedS3Buckets {
		if p = strings.TrimSpace(p); p != "" {
			p = strings.TrimPrefix(p, "s3://")
			p = strings.TrimLeft(p, "/")
			g.allowedS3 = append(g.allowedS3, p)
		}
	}
	for _, p := range cfg.AllowedLocalPaths {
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
	for _, raw := range cfg.AllowedHTTPPrefixes {
		if raw = strings.TrimSpace(raw); raw != "" {
			if u, err := url.Parse(raw); err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" {
				u.Scheme = strings.ToLower(u.Scheme)
				u.Host = strings.ToLower(u.Host)
				g.allowedHTTP = append(g.allowedHTTP, u)
			}
		}
	}
	return g
}

// AuthorizeSource validates rawURI against the configured allowlists before any I/O.
func (g *DefaultPolicyGuard) AuthorizeSource(_ context.Context, _ auth.KeyInfo, rawURI string) (ResolvedURI, error) {
	raw := strings.TrimSpace(rawURI)
	if raw == "" {
		return ResolvedURI{}, fmt.Errorf("%w: empty source URI", ErrInvalidSpec)
	}
	if len(g.allowedS3) == 0 && len(g.allowedLocal) == 0 && len(g.allowedHTTP) == 0 {
		return ResolvedURI{}, fmt.Errorf("%w: server-side load is disabled (no allowed_s3_buckets, allowed_local_paths, or allowed_http_prefixes configured)", ErrForbidden)
	}

	lower := strings.ToLower(raw)
	switch {
	case strings.HasPrefix(lower, "iceberg:rest://"),
		strings.HasPrefix(lower, "iceberg:rest+http://"),
		strings.HasPrefix(lower, "iceberg:rest+https://"):
		return g.authorizeIcebergREST(raw)
	case strings.HasPrefix(lower, "iceberg://"):
		return g.authorizeIcebergDirect(raw)
	case strings.HasPrefix(lower, "s3://"):
		base, err := stripOptionalSnapshotSuffix(raw)
		if err != nil {
			return ResolvedURI{}, err
		}
		return g.authorizeS3(base)
	case strings.HasPrefix(lower, "http://"), strings.HasPrefix(lower, "https://"):
		return g.authorizeHTTP(raw)
	case strings.HasPrefix(lower, "file://"):
		base, err := stripOptionalSnapshotSuffix(raw)
		if err != nil {
			return ResolvedURI{}, err
		}
		u, err := url.Parse(base)
		if err != nil {
			return ResolvedURI{}, fmt.Errorf("%w: invalid file URI %q: %v", ErrInvalidSpec, raw, err)
		}
		if u.Host != "" && !strings.EqualFold(u.Host, "localhost") {
			return ResolvedURI{}, fmt.Errorf("%w: file URI host %q is not permitted", ErrForbidden, u.Host)
		}
		return g.authorizeLocal(raw, u.Path)
	case strings.Contains(raw, "://"):
		return ResolvedURI{}, fmt.Errorf("%w: unsupported URI scheme in %q", ErrForbidden, raw)
	default:
		return g.authorizeLocal(raw, raw)
	}
}

func stripOptionalSnapshotSuffix(raw string) (string, error) {
	idx := strings.LastIndex(raw, "@snapshot=")
	if idx < 0 {
		return raw, nil
	}
	idStr := strings.TrimSpace(raw[idx+len("@snapshot="):])
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil || id <= 0 {
		return "", fmt.Errorf("%w: invalid @snapshot=%q in %q", ErrInvalidSpec, idStr, raw)
	}
	return raw[:idx], nil
}

func (g *DefaultPolicyGuard) authorizeIcebergDirect(raw string) (ResolvedURI, error) {
	base, err := stripOptionalSnapshotSuffix(raw)
	if err != nil {
		return ResolvedURI{}, err
	}
	lower := strings.ToLower(base)
	if strings.HasPrefix(lower, "iceberg://file://") {
		u, uerr := url.Parse(base[len("iceberg://"):])
		if uerr != nil {
			return ResolvedURI{}, fmt.Errorf("%w: invalid iceberg file URI %q: %v", ErrInvalidSpec, raw, uerr)
		}
		if u.Host != "" && !strings.EqualFold(u.Host, "localhost") {
			return ResolvedURI{}, fmt.Errorf("%w: file URI host %q is not permitted", ErrForbidden, u.Host)
		}
		return g.authorizeLocal(raw, u.Path)
	}
	if strings.HasPrefix(lower, "iceberg:///") {
		return g.authorizeLocal(raw, base[len("iceberg://"):])
	}
	s3URI := "s3://" + base[len("iceberg://"):]
	res, err := g.authorizeS3(s3URI)
	if err != nil {
		return ResolvedURI{}, err
	}
	res.Raw = raw
	return res, nil
}

func (g *DefaultPolicyGuard) authorizeIcebergREST(raw string) (ResolvedURI, error) {
	base, err := stripOptionalSnapshotSuffix(raw)
	if err != nil {
		return ResolvedURI{}, err
	}
	lower := strings.ToLower(base)
	var rest string
	var forcedScheme string
	switch {
	case strings.HasPrefix(lower, "iceberg:rest+http://"):
		forcedScheme = "http"
		rest = base[len("iceberg:rest+http://"):]
	case strings.HasPrefix(lower, "iceberg:rest+https://"):
		forcedScheme = "https"
		rest = base[len("iceberg:rest+https://"):]
	default:
		rest = base[len("iceberg:rest://"):]
	}
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return ResolvedURI{}, fmt.Errorf("%w: invalid iceberg REST URI %q", ErrInvalidSpec, raw)
	}
	host := rest[:slash]
	if strings.ContainsRune(host, '@') {
		return ResolvedURI{}, fmt.Errorf("%w: embedded credentials not allowed in iceberg REST URI %q", ErrForbidden, raw)
	}
	ident := strings.Trim(rest[slash+1:], "/")
	for _, seg := range strings.Split(ident, "/") {
		if seg == ".." {
			return ResolvedURI{}, fmt.Errorf("%w: path traversal rejected in %q", ErrForbidden, raw)
		}
	}
	parts := strings.Split(ident, ".")
	if len(parts) < 2 {
		return ResolvedURI{}, fmt.Errorf("%w: invalid iceberg REST table identifier %q", ErrInvalidSpec, ident)
	}
	for _, p := range parts {
		if p == "" {
			return ResolvedURI{}, fmt.Errorf("%w: empty namespace/table segment in %q", ErrInvalidSpec, raw)
		}
	}

	if forcedScheme != "" {
		res, aerr := g.authorizeHTTP(forcedScheme + "://" + host + "/v1")
		if aerr != nil {
			return ResolvedURI{}, aerr
		}
		res.Raw = raw
		return res, nil
	}
	if res, aerr := g.authorizeHTTP("https://" + host + "/v1"); aerr == nil {
		res.Raw = raw
		return res, nil
	}
	res, aerr := g.authorizeHTTP("http://" + host + "/v1")
	if aerr != nil {
		return ResolvedURI{}, aerr
	}
	res.Raw = raw
	return res, nil
}

func (g *DefaultPolicyGuard) authorizeS3(raw string) (ResolvedURI, error) {
	if len(g.allowedS3) == 0 {
		return ResolvedURI{}, fmt.Errorf("%w: S3 source %q is not allowlisted", ErrForbidden, raw)
	}
	rest := raw[len("s3://"):]
	bucket, key, _ := strings.Cut(rest, "/")
	if bucket == "" || strings.ContainsAny(bucket, "*?[]") {
		return ResolvedURI{}, fmt.Errorf("%w: invalid S3 bucket in %q", ErrInvalidSpec, raw)
	}
	if key == "" {
		return ResolvedURI{}, fmt.Errorf("%w: missing S3 key in %q", ErrInvalidSpec, raw)
	}
	// Reject path traversal segments in S3 keys.
	for _, seg := range strings.Split(key, "/") {
		if seg == ".." {
			return ResolvedURI{}, fmt.Errorf("%w: path traversal in S3 URI %q", ErrForbidden, raw)
		}
	}
	target := bucket + "/" + key
	if !g.matchS3Allowlist(target) {
		return ResolvedURI{}, fmt.Errorf("%w: S3 source %q is not in ingest.load.allowed_s3_buckets", ErrForbidden, raw)
	}
	return ResolvedURI{
		Raw:       raw,
		Canonical: "s3://" + target,
		Scheme:    SchemeS3,
		Bucket:    bucket,
		Key:       key,
		HasGlob:   hasGlobMeta(key),
	}, nil
}

func (g *DefaultPolicyGuard) matchS3Allowlist(target string) bool {
	for _, pattern := range g.allowedS3 {
		if matchS3Pattern(pattern, target) {
			return true
		}
	}
	return false
}

// matchS3Pattern matches bucket/key against an allowlist pattern:
//   - "bucket" matches any key in that bucket ("bucket/*")
//   - "bucket/prefix/*" matches any key under bucket/prefix/ (including nested "/")
//   - standard path.Match globs are also supported.
func matchS3Pattern(pattern, target string) bool {
	if pattern == "*" {
		return true
	}
	if !strings.Contains(pattern, "/") {
		bucket, _, _ := strings.Cut(target, "/")
		ok, err := path.Match(pattern, bucket)
		return err == nil && ok
	}
	if prefix, ok := strings.CutSuffix(pattern, "/*"); ok && !hasGlobMeta(prefix) {
		return strings.HasPrefix(target, prefix+"/")
	}
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok && !hasGlobMeta(prefix) {
		return strings.HasPrefix(target, prefix)
	}
	if ok, err := path.Match(pattern, target); err == nil && ok {
		return true
	}
	return matchDoublestar(pattern, target)
}

func (g *DefaultPolicyGuard) authorizeLocal(raw, localPath string) (ResolvedURI, error) {
	if len(g.allowedLocal) == 0 {
		return ResolvedURI{}, fmt.Errorf("%w: local path %q is not allowlisted", ErrForbidden, raw)
	}
	if localPath == "" {
		return ResolvedURI{}, fmt.Errorf("%w: empty local path in %q", ErrInvalidSpec, raw)
	}
	// Reject explicit ".." path traversal segments before and after cleaning.
	for _, seg := range strings.Split(filepath.ToSlash(localPath), "/") {
		if seg == ".." {
			return ResolvedURI{}, fmt.Errorf("%w: path traversal rejected in %q", ErrForbidden, raw)
		}
	}
	abs, err := filepath.Abs(localPath)
	if err != nil {
		return ResolvedURI{}, fmt.Errorf("%w: invalid local path %q: %v", ErrInvalidSpec, raw, err)
	}

	isGlob := hasGlobMeta(abs)
	checkPath := abs
	if isGlob {
		checkPath = staticGlobPrefixDir(abs)
	}
	canonical, err := resolveCanonicalPath(checkPath)
	if err != nil {
		return ResolvedURI{}, fmt.Errorf("%w: local path %q cannot be resolved: %v", ErrForbidden, raw, err)
	}
	if !g.isWithinAllowedLocal(canonical) {
		return ResolvedURI{}, fmt.Errorf("%w: local path %q escapes ingest.load.allowed_local_paths", ErrForbidden, raw)
	}

	outPath := abs
	if !isGlob {
		outPath = canonical
	}
	return ResolvedURI{
		Raw:       raw,
		Canonical: "file://" + filepath.ToSlash(outPath),
		Scheme:    SchemeLocal,
		LocalPath: outPath,
		HasGlob:   isGlob,
	}, nil
}

func (g *DefaultPolicyGuard) isWithinAllowedLocal(canonical string) bool {
	canonical = filepath.Clean(canonical)
	for _, root := range g.allowedLocal {
		root = filepath.Clean(root)
		if canonical == root {
			return true
		}
		if root == string(filepath.Separator) {
			return strings.HasPrefix(canonical, root)
		}
		if strings.HasPrefix(canonical, root+string(filepath.Separator)) {
			return true
		}
	}
	return false
}

func (g *DefaultPolicyGuard) authorizeHTTP(raw string) (ResolvedURI, error) {
	if len(g.allowedHTTP) == 0 {
		return ResolvedURI{}, fmt.Errorf("%w: HTTP source %q is not allowlisted", ErrForbidden, raw)
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return ResolvedURI{}, fmt.Errorf("%w: invalid HTTP URL %q", ErrInvalidSpec, raw)
	}
	if u.User != nil {
		return ResolvedURI{}, fmt.Errorf("%w: embedded credentials not allowed in HTTP URL %q", ErrForbidden, raw)
	}
	u.Scheme = strings.ToLower(u.Scheme)
	u.Host = strings.ToLower(u.Host)
	if u.Scheme != "http" && u.Scheme != "https" {
		return ResolvedURI{}, fmt.Errorf("%w: unsupported scheme %q", ErrForbidden, u.Scheme)
	}
	// Reject raw ".." path segments to prevent prefix-bypass tricks.
	for _, seg := range strings.Split(u.Path, "/") {
		if seg == ".." {
			return ResolvedURI{}, fmt.Errorf("%w: path traversal rejected in %q", ErrForbidden, raw)
		}
	}
	if !g.matchHTTPAllowlist(u) {
		return ResolvedURI{}, fmt.Errorf("%w: HTTP source %q is not in ingest.load.allowed_http_prefixes", ErrForbidden, raw)
	}
	scheme := SchemeHTTPS
	if u.Scheme == "http" {
		scheme = SchemeHTTP
	}
	return ResolvedURI{
		Raw:       raw,
		Canonical: u.String(),
		Scheme:    scheme,
	}, nil
}

func (g *DefaultPolicyGuard) matchHTTPAllowlist(target *url.URL) bool {
	for _, prefix := range g.allowedHTTP {
		if prefix.Scheme != target.Scheme {
			continue
		}
		if !sameHostPort(prefix, target) {
			continue
		}
		if matchURLPathPrefix(prefix.Path, target.Path) {
			return true
		}
	}
	return false
}

func sameHostPort(a, b *url.URL) bool {
	if !strings.EqualFold(a.Hostname(), b.Hostname()) {
		return false
	}
	return effectivePort(a) == effectivePort(b)
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if u.Scheme == "https" {
		return "443"
	}
	return "80"
}

func matchURLPathPrefix(prefixPath, targetPath string) bool {
	if prefixPath == "" || prefixPath == "/" {
		return true
	}
	cleanPrefix := path.Clean(prefixPath)
	cleanTarget := path.Clean(targetPath)
	if cleanTarget == cleanPrefix {
		return true
	}
	if strings.HasSuffix(prefixPath, "/") {
		return strings.HasPrefix(targetPath, prefixPath)
	}
	return strings.HasPrefix(cleanTarget, cleanPrefix+"/")
}

// resolveCanonicalPath resolves symlinks on p, walking up to the deepest
// existing ancestor when the leaf does not exist yet so allowlist checks work
// before stat/glob without ever trusting uncanonicalized symlinks.
func resolveCanonicalPath(p string) (string, error) {
	cleaned := filepath.Clean(p)
	if resolved, err := filepath.EvalSymlinks(cleaned); err == nil {
		return filepath.Clean(resolved), nil
	}
	var tail []string
	cur := cleaned
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), nil
		}
	}
}

func hasGlobMeta(s string) bool {
	return strings.ContainsAny(s, "*?[")
}

func staticGlobPrefixDir(absPath string) string {
	idx := strings.IndexAny(absPath, "*?[")
	if idx < 0 {
		return absPath
	}
	prefix := absPath[:idx]
	if strings.HasSuffix(prefix, string(filepath.Separator)) {
		return filepath.Clean(prefix)
	}
	return filepath.Dir(prefix)
}

// matchDoublestar matches glob patterns containing ** across "/" separators
// as well as standard *, ?, [...] path wildcards.
func matchDoublestar(pattern, name string) bool {
	if !strings.Contains(pattern, "**") {
		ok, err := path.Match(pattern, name)
		return err == nil && ok
	}
	parts := strings.Split(pattern, "**")
	pos := 0
	for i, part := range parts {
		if part == "" {
			continue
		}
		if i == 0 {
			if !strings.HasPrefix(name, part) {
				return false
			}
			pos = len(part)
			continue
		}
		if i == len(parts)-1 {
			return strings.HasSuffix(name[pos:], part)
		}
		idx := strings.Index(name[pos:], part)
		if idx < 0 {
			return false
		}
		pos += idx + len(part)
	}
	return true
}
