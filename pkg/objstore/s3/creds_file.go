package s3

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/lynxbase/lynxdb/pkg/objstore"
)

type sharedFileCredentialsProvider struct {
	getenv func(string) string
}

func (p *sharedFileCredentialsProvider) Retrieve(_ context.Context) (objstore.Credentials, error) {
	profile := strings.TrimSpace(p.getenv("AWS_PROFILE"))
	if profile == "" {
		profile = strings.TrimSpace(p.getenv("AWS_DEFAULT_PROFILE"))
	}
	if profile == "" {
		profile = "default"
	}

	home := strings.TrimSpace(p.getenv("HOME"))
	if home == "" {
		home, _ = os.UserHomeDir()
	}

	credsFile := strings.TrimSpace(p.getenv("AWS_SHARED_CREDENTIALS_FILE"))
	explicitCreds := credsFile != ""
	if credsFile == "" && home != "" {
		credsFile = filepath.Join(home, ".aws", "credentials")
	}

	cfgFile := strings.TrimSpace(p.getenv("AWS_CONFIG_FILE"))
	explicitCfg := cfgFile != ""
	if cfgFile == "" && home != "" {
		cfgFile = filepath.Join(home, ".aws", "config")
	}

	if credsFile != "" {
		creds, found, err := parseAWSINIFile(credsFile, profile, false)
		if err != nil {
			if explicitCreds || !os.IsNotExist(err) {
				return objstore.Credentials{}, fmt.Errorf("read %s: %w", credsFile, err)
			}
		} else if found && creds.AccessKeyID != "" && creds.SecretAccessKey != "" {
			return creds, nil
		}
	}

	if cfgFile != "" {
		creds, found, err := parseAWSINIFile(cfgFile, profile, true)
		if err != nil {
			if explicitCfg || !os.IsNotExist(err) {
				return objstore.Credentials{}, fmt.Errorf("read %s: %w", cfgFile, err)
			}
		} else if found && creds.AccessKeyID != "" && creds.SecretAccessKey != "" {
			return creds, nil
		}
	}

	return objstore.Credentials{}, errProviderNotConfigured
}

func parseAWSINIFile(path, wantProfile string, isConfigFile bool) (objstore.Credentials, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return objstore.Credentials{}, false, err
	}

	inTarget := false
	foundSection := false
	var out objstore.Credentials

	for line := range strings.SplitSeq(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' || line[0] == ';' {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			sec := strings.TrimSpace(line[1 : len(line)-1])
			if isConfigFile && strings.HasPrefix(sec, "profile ") {
				sec = strings.TrimSpace(strings.TrimPrefix(sec, "profile "))
			}
			inTarget = sec == wantProfile
			if inTarget {
				foundSection = true
			}

			continue
		}
		if !inTarget {
			continue
		}

		eq := strings.IndexByte(line, '=')
		if eq < 0 {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(line[:eq]))
		v := stripINICommentAndQuotes(strings.TrimSpace(line[eq+1:]))

		switch k {
		case "aws_access_key_id":
			out.AccessKeyID = v
		case "aws_secret_access_key":
			out.SecretAccessKey = v
		case "aws_session_token":
			out.SessionToken = v
		}
	}

	return out, foundSection, nil
}

func stripINICommentAndQuotes(v string) string {
	if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
		return v[1 : len(v)-1]
	}
	for i := 0; i < len(v); i++ {
		if (v[i] == '#' || v[i] == ';') && i > 0 && (v[i-1] == ' ' || v[i-1] == '\t') {
			return strings.TrimSpace(v[:i])
		}
	}

	return v
}
