package load

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/lynxbase/lynxdb/pkg/auth"
)

// localFileETag builds a deterministic content-version tag from mtime_ns, size,
// and inode so interrupted local loads detect replaced files on --resume.
func localFileETag(info os.FileInfo) string {
	return fmt.Sprintf("local:%x:%x:%x", info.ModTime().UnixNano(), info.Size(), fileInode(info))
}

// expandLocal expands a resolved local path or glob in deterministic lexical
// name order, re-authorizing every matched file through guard after symlink
// resolution so symlinks inside an allowlisted directory can never escape.
func expandLocal(ctx context.Context, guard PolicyGuard, principal auth.KeyInfo, res ResolvedURI) ([]SourceObject, error) {
	var paths []string
	if res.HasGlob {
		matches, err := filepath.Glob(res.LocalPath)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid glob %q: %v", ErrInvalidSpec, res.Raw, err)
		}
		if len(matches) == 0 {
			return nil, fmt.Errorf("%w: local glob %q matched 0 files", ErrNoMatch, res.Raw)
		}
		sort.Strings(matches)
		paths = matches
	} else {
		paths = []string{res.LocalPath}
	}

	out := make([]SourceObject, 0, len(paths))
	for _, p := range paths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Re-run PolicyGuard on each concrete file to block symlink escapes.
		checked, err := guard.AuthorizeSource(ctx, principal, p)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(checked.LocalPath)
		if err != nil {
			return nil, fmt.Errorf("stat %s: %w", checked.LocalPath, err)
		}
		if info.IsDir() {
			if !res.HasGlob {
				return nil, fmt.Errorf("%w: %s is a directory", ErrInvalidSpec, checked.LocalPath)
			}
			continue
		}
		out = append(out, SourceObject{
			URI:       checked.Canonical,
			Scheme:    SchemeLocal,
			LocalPath: checked.LocalPath,
			Size:      info.Size(),
			ETag:      localFileETag(info),
		})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: local source %q matched no regular files", ErrNoMatch, res.Raw)
	}
	return out, nil
}
