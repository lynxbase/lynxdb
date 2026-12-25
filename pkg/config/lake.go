package config

import (
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	DefaultLakeShutdownTimeout       = 30 * time.Second
	DefaultLakeWorkers               = 8
	DefaultLakeMaxMemory             = 2 * GB
	DefaultLakeMaxOverhead           = 0.055
	DefaultLakeVBlockRows            = uint32(16384)
	DefaultLakeMinVBlockRows         = uint32(4096)
	DefaultLakeMaxVBlockRows         = uint32(65536)
	DefaultLakeManifestFlushEvery    = 64
	DefaultLakeManifestFlushInterval = 10 * time.Second
	DefaultLakeStaleSourceRetries    = 2
	DefaultLakeMaxDeliveryAttempts   = 3
	DefaultLakeSQSWaitTime           = 20 * time.Second
	DefaultLakeSQSVisibilityTimeout  = 300 * time.Second
	DefaultLakeSQSMaxLeaseDuration   = 30 * time.Minute
)

var envVarPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// ExpandLakeEnv expands ${VAR_NAME} placeholders in s using getenv (defaulting
// to os.Getenv when nil). Placeholders referencing unset variables resolve to "".
func ExpandLakeEnv(s string, getenv func(string) string) string {
	if !strings.Contains(s, "${") {
		return s
	}
	if getenv == nil {
		getenv = os.Getenv
	}

	return envVarPattern.ReplaceAllStringFunc(s, func(match string) string {
		sub := envVarPattern.FindStringSubmatch(match)
		if len(sub) != 2 {
			return match
		}

		return getenv(sub[1])
	})
}

// ExtractSingleEnvVarRef returns ("VAR_NAME", true) when s is an exact single
// "${VAR_NAME}" placeholder (such as one produced from SQL env('VAR_NAME')).
func ExtractSingleEnvVarRef(s string) (string, bool) {
	m := envVarPattern.FindStringSubmatch(strings.TrimSpace(s))
	if len(m) == 2 && m[0] == strings.TrimSpace(s) {
		return m[1], true
	}

	return "", false
}

// LakeConfig holds unified configuration for Lake Indexer workers and named
// credential profiles.
type LakeConfig struct {
	MaxTotalMemory  ByteSize                        `yaml:"max_total_memory"      json:"max_total_memory"`
	ShutdownTimeout Duration                        `yaml:"shutdown_timeout"      json:"shutdown_timeout"`
	Credentials     map[string]LakeCredentialConfig `yaml:"credentials,omitempty" json:"credentials,omitempty"`
	Indexers        []LakeIndexerConfig             `yaml:"indexers,omitempty"    json:"indexers,omitempty"`
}

// LakeCredentialConfig defines a reusable named credential profile for S3, SQS,
// or Apache Kafka connections under lake.credentials.<name>.
type LakeCredentialConfig struct {
	// AWS / S3 / SQS credentials.
	Region          string `yaml:"region,omitempty"            json:"region,omitempty"`
	AccessKeyID     string `yaml:"access_key_id,omitempty"     json:"access_key_id,omitempty"`
	SecretAccessKey string `yaml:"secret_access_key,omitempty" json:"secret_access_key,omitempty"`
	SessionToken    string `yaml:"session_token,omitempty"     json:"session_token,omitempty"`
	Anonymous       bool   `yaml:"anonymous,omitempty"         json:"anonymous,omitempty"`

	// Apache Kafka SASL / TLS credentials.
	SASLMechanism         string `yaml:"sasl_mechanism,omitempty"           json:"sasl_mechanism,omitempty"`
	SASLUsername          string `yaml:"sasl_username,omitempty"            json:"sasl_username,omitempty"`
	SASLPassword          string `yaml:"sasl_password,omitempty"            json:"sasl_password,omitempty"`
	TLSEnabled            bool   `yaml:"tls_enabled,omitempty"              json:"tls_enabled,omitempty"`
	TLSCAFile             string `yaml:"tls_ca_file,omitempty"              json:"tls_ca_file,omitempty"`
	TLSCertFile           string `yaml:"tls_cert_file,omitempty"            json:"tls_cert_file,omitempty"`
	TLSKeyFile            string `yaml:"tls_key_file,omitempty"             json:"tls_key_file,omitempty"`
	TLSKeyPEM             string `yaml:"tls_key_pem,omitempty"              json:"tls_key_pem,omitempty"`
	TLSInsecureSkipVerify bool   `yaml:"tls_insecure_skip_verify,omitempty" json:"tls_insecure_skip_verify,omitempty"`
}

// Redacted returns a copy of c with all non-empty secret fields masked.
func (c LakeCredentialConfig) Redacted() LakeCredentialConfig {
	if c.SecretAccessKey != "" {
		c.SecretAccessKey = RedactedSecret
	}
	if c.SessionToken != "" {
		c.SessionToken = RedactedSecret
	}
	if c.SASLPassword != "" {
		c.SASLPassword = RedactedSecret
	}
	if c.TLSKeyPEM != "" {
		c.TLSKeyPEM = RedactedSecret
	}

	return c
}

// ExpandEnv returns a copy of c with ${ENV_VAR} placeholders expanded.
func (c LakeCredentialConfig) ExpandEnv(getenv func(string) string) LakeCredentialConfig {
	c.Region = ExpandLakeEnv(c.Region, getenv)
	c.AccessKeyID = ExpandLakeEnv(c.AccessKeyID, getenv)
	c.SecretAccessKey = ExpandLakeEnv(c.SecretAccessKey, getenv)
	c.SessionToken = ExpandLakeEnv(c.SessionToken, getenv)
	c.SASLMechanism = ExpandLakeEnv(c.SASLMechanism, getenv)
	c.SASLUsername = ExpandLakeEnv(c.SASLUsername, getenv)
	c.SASLPassword = ExpandLakeEnv(c.SASLPassword, getenv)
	c.TLSCAFile = ExpandLakeEnv(c.TLSCAFile, getenv)
	c.TLSCertFile = ExpandLakeEnv(c.TLSCertFile, getenv)
	c.TLSKeyFile = ExpandLakeEnv(c.TLSKeyFile, getenv)
	c.TLSKeyPEM = ExpandLakeEnv(c.TLSKeyPEM, getenv)

	return c
}

// LakeIndexerConfig defines one event-driven Lake Indexer worker.
type LakeIndexerConfig struct {
	Name         string                   `yaml:"name"              json:"name"`
	Enabled      *bool                    `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	Queue        LakeQueueConfig          `yaml:"queue"             json:"queue"`
	Source       LakeSourceConfig         `yaml:"source"            json:"source"`
	SidecarStore LakeSidecarStoreConfig   `yaml:"sidecar_store"     json:"sidecar_store"`
	Options      LakeIndexerOptionsConfig `yaml:"options,omitempty" json:"options"`
}

// IsEnabled reports whether the indexer is enabled (defaults to true when omitted).
func (c LakeIndexerConfig) IsEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// Clone returns a deep copy of c.
func (c LakeIndexerConfig) Clone() LakeIndexerConfig {
	cp := c
	if c.Enabled != nil {
		v := *c.Enabled
		cp.Enabled = &v
	}
	if c.Queue.SQS != nil {
		sqs := *c.Queue.SQS
		cp.Queue.SQS = &sqs
	}
	if c.Queue.Kafka != nil {
		kf := *c.Queue.Kafka
		if len(kf.Brokers) > 0 {
			kf.Brokers = append([]string(nil), kf.Brokers...)
		}
		cp.Queue.Kafka = &kf
	}
	if c.SidecarStore.Local != nil {
		loc := *c.SidecarStore.Local
		cp.SidecarStore.Local = &loc
	}
	if c.SidecarStore.S3 != nil {
		s3c := *c.SidecarStore.S3
		cp.SidecarStore.S3 = &s3c
	}
	if len(c.Options.TimeFields) > 0 {
		cp.Options.TimeFields = append([]string(nil), c.Options.TimeFields...)
	}

	return cp
}

// Redacted returns a deep copy of c with all inline secret fields masked.
func (c LakeIndexerConfig) Redacted() LakeIndexerConfig {
	cp := c.Clone()
	if cp.Queue.SQS != nil {
		if cp.Queue.SQS.SecretAccessKey != "" {
			cp.Queue.SQS.SecretAccessKey = RedactedSecret
		}
		if cp.Queue.SQS.SessionToken != "" {
			cp.Queue.SQS.SessionToken = RedactedSecret
		}
	}
	if cp.Queue.Kafka != nil {
		if cp.Queue.Kafka.SASLPassword != "" {
			cp.Queue.Kafka.SASLPassword = RedactedSecret
		}
		if cp.Queue.Kafka.TLSKeyPEM != "" {
			cp.Queue.Kafka.TLSKeyPEM = RedactedSecret
		}
	}
	if cp.Source.SecretAccessKey != "" {
		cp.Source.SecretAccessKey = RedactedSecret
	}
	if cp.Source.SessionToken != "" {
		cp.Source.SessionToken = RedactedSecret
	}
	if cp.SidecarStore.S3 != nil {
		if cp.SidecarStore.S3.SecretAccessKey != "" {
			cp.SidecarStore.S3.SecretAccessKey = RedactedSecret
		}
		if cp.SidecarStore.S3.SessionToken != "" {
			cp.SidecarStore.S3.SessionToken = RedactedSecret
		}
	}

	return cp
}

// ExpandEnv returns a deep copy of c with ${ENV_VAR} placeholders expanded.
func (c LakeIndexerConfig) ExpandEnv(getenv func(string) string) LakeIndexerConfig {
	cp := c.Clone()
	if cp.Queue.SQS != nil {
		s := cp.Queue.SQS
		s.QueueURL = ExpandLakeEnv(s.QueueURL, getenv)
		s.Region = ExpandLakeEnv(s.Region, getenv)
		s.Endpoint = ExpandLakeEnv(s.Endpoint, getenv)
		s.AccessKeyID = ExpandLakeEnv(s.AccessKeyID, getenv)
		s.SecretAccessKey = ExpandLakeEnv(s.SecretAccessKey, getenv)
		s.SessionToken = ExpandLakeEnv(s.SessionToken, getenv)
	}
	if cp.Queue.Kafka != nil {
		k := cp.Queue.Kafka
		for i := range k.Brokers {
			k.Brokers[i] = ExpandLakeEnv(k.Brokers[i], getenv)
		}
		k.Topic = ExpandLakeEnv(k.Topic, getenv)
		k.GroupID = ExpandLakeEnv(k.GroupID, getenv)
		k.DLQTopic = ExpandLakeEnv(k.DLQTopic, getenv)
		k.SASLMechanism = ExpandLakeEnv(k.SASLMechanism, getenv)
		k.SASLUsername = ExpandLakeEnv(k.SASLUsername, getenv)
		k.SASLPassword = ExpandLakeEnv(k.SASLPassword, getenv)
		k.TLSCAFile = ExpandLakeEnv(k.TLSCAFile, getenv)
		k.TLSCertFile = ExpandLakeEnv(k.TLSCertFile, getenv)
		k.TLSKeyFile = ExpandLakeEnv(k.TLSKeyFile, getenv)
		k.TLSKeyPEM = ExpandLakeEnv(k.TLSKeyPEM, getenv)
	}
	cp.Source.Bucket = ExpandLakeEnv(cp.Source.Bucket, getenv)
	cp.Source.Prefix = ExpandLakeEnv(cp.Source.Prefix, getenv)
	cp.Source.Region = ExpandLakeEnv(cp.Source.Region, getenv)
	cp.Source.Endpoint = ExpandLakeEnv(cp.Source.Endpoint, getenv)
	cp.Source.AccessKeyID = ExpandLakeEnv(cp.Source.AccessKeyID, getenv)
	cp.Source.SecretAccessKey = ExpandLakeEnv(cp.Source.SecretAccessKey, getenv)
	cp.Source.SessionToken = ExpandLakeEnv(cp.Source.SessionToken, getenv)
	if cp.SidecarStore.Local != nil {
		cp.SidecarStore.Local.Dir = ExpandLakeEnv(cp.SidecarStore.Local.Dir, getenv)
	}
	if cp.SidecarStore.S3 != nil {
		s := cp.SidecarStore.S3
		s.Bucket = ExpandLakeEnv(s.Bucket, getenv)
		s.Prefix = ExpandLakeEnv(s.Prefix, getenv)
		s.Region = ExpandLakeEnv(s.Region, getenv)
		s.Endpoint = ExpandLakeEnv(s.Endpoint, getenv)
		s.AccessKeyID = ExpandLakeEnv(s.AccessKeyID, getenv)
		s.SecretAccessKey = ExpandLakeEnv(s.SecretAccessKey, getenv)
		s.SessionToken = ExpandLakeEnv(s.SessionToken, getenv)
	}

	return cp
}

// LakeQueueConfig selects and configures either an "sqs" or "kafka" event queue.
type LakeQueueConfig struct {
	Type  string                `yaml:"type"            json:"type"`
	SQS   *LakeSQSQueueConfig   `yaml:"sqs,omitempty"   json:"sqs,omitempty"`
	Kafka *LakeKafkaQueueConfig `yaml:"kafka,omitempty" json:"kafka,omitempty"`
}

// UnmarshalJSON accepts both nested {"type":"kafka","kafka":{...}} and flattened
// {"type":"kafka","brokers":[...],"topic":"..."} representations.
func (q *LakeQueueConfig) UnmarshalJSON(data []byte) error {
	type nestedAlias LakeQueueConfig
	var nested nestedAlias
	if err := json.Unmarshal(data, &nested); err != nil {
		return err
	}
	q.Type = strings.ToLower(strings.TrimSpace(nested.Type))
	q.SQS = nested.SQS
	q.Kafka = nested.Kafka

	switch q.Type {
	case "sqs":
		if q.SQS == nil {
			var flat LakeSQSQueueConfig
			if err := json.Unmarshal(data, &flat); err != nil {
				return err
			}
			if flat.QueueURL != "" || flat.Region != "" || flat.Endpoint != "" || flat.Credentials != "" || flat.Format != "" {
				q.SQS = &flat
			}
		}
	case "kafka":
		if q.Kafka == nil {
			var flat LakeKafkaQueueConfig
			if err := json.Unmarshal(data, &flat); err != nil {
				return err
			}
			if len(flat.Brokers) > 0 || flat.Topic != "" || flat.GroupID != "" || flat.Credentials != "" || flat.Format != "" {
				q.Kafka = &flat
			}
		}
	}

	return nil
}

// LakeSQSQueueConfig configures an Amazon SQS event consumer.
type LakeSQSQueueConfig struct {
	QueueURL            string   `yaml:"queue_url"                       json:"queue_url"`
	Region              string   `yaml:"region,omitempty"                json:"region,omitempty"`
	Endpoint            string   `yaml:"endpoint,omitempty"              json:"endpoint,omitempty"`
	Credentials         string   `yaml:"credentials,omitempty"           json:"credentials,omitempty"`
	AccessKeyID         string   `yaml:"access_key_id,omitempty"         json:"access_key_id,omitempty"`
	SecretAccessKey     string   `yaml:"secret_access_key,omitempty"     json:"secret_access_key,omitempty"`
	SessionToken        string   `yaml:"session_token,omitempty"         json:"session_token,omitempty"`
	Anonymous           bool     `yaml:"anonymous,omitempty"             json:"anonymous,omitempty"`
	Format              string   `yaml:"format,omitempty"                json:"format,omitempty"`
	WaitTime            Duration `yaml:"wait_time,omitempty"             json:"wait_time,omitempty"`
	VisibilityTimeout   Duration `yaml:"visibility_timeout,omitempty"    json:"visibility_timeout,omitempty"`
	HeartbeatInterval   Duration `yaml:"heartbeat_interval,omitempty"    json:"heartbeat_interval,omitempty"`
	MaxLeaseDuration    Duration `yaml:"max_lease_duration,omitempty"    json:"max_lease_duration,omitempty"`
	MaxDeliveryAttempts int      `yaml:"max_delivery_attempts,omitempty" json:"max_delivery_attempts,omitempty"`
}

// EffectiveFormat returns the normalized SQS payload format (default "auto").
func (s LakeSQSQueueConfig) EffectiveFormat() string {
	f := strings.ToLower(strings.TrimSpace(s.Format))
	if f == "" {
		return "auto"
	}

	return f
}

// EffectiveWaitTime returns the long-poll wait duration (default 20s).
func (s LakeSQSQueueConfig) EffectiveWaitTime() time.Duration {
	if s.WaitTime.Duration() > 0 {
		return s.WaitTime.Duration()
	}

	return DefaultLakeSQSWaitTime
}

// EffectiveVisibilityTimeout returns the SQS visibility timeout (default 300s).
func (s LakeSQSQueueConfig) EffectiveVisibilityTimeout() time.Duration {
	if s.VisibilityTimeout.Duration() > 0 {
		return s.VisibilityTimeout.Duration()
	}

	return DefaultLakeSQSVisibilityTimeout
}

// EffectiveHeartbeatInterval returns the visibility renewal interval
// (default visibility_timeout / 2).
func (s LakeSQSQueueConfig) EffectiveHeartbeatInterval() time.Duration {
	if s.HeartbeatInterval.Duration() > 0 {
		return s.HeartbeatInterval.Duration()
	}

	return s.EffectiveVisibilityTimeout() / 2
}

// EffectiveMaxLeaseDuration returns the maximum lease renewal cap (default 30m).
func (s LakeSQSQueueConfig) EffectiveMaxLeaseDuration() time.Duration {
	if s.MaxLeaseDuration.Duration() > 0 {
		return s.MaxLeaseDuration.Duration()
	}

	return DefaultLakeSQSMaxLeaseDuration
}

// EffectiveMaxDeliveryAttempts returns the poison-pill attempt limit (default 3).
func (s LakeSQSQueueConfig) EffectiveMaxDeliveryAttempts() int {
	if s.MaxDeliveryAttempts > 0 {
		return s.MaxDeliveryAttempts
	}

	return DefaultLakeMaxDeliveryAttempts
}

// LakeKafkaQueueConfig configures an Apache Kafka event consumer.
type LakeKafkaQueueConfig struct {
	Brokers               []string `yaml:"brokers"                          json:"brokers"`
	Topic                 string   `yaml:"topic"                            json:"topic"`
	GroupID               string   `yaml:"group_id"                         json:"group_id"`
	Format                string   `yaml:"format,omitempty"                 json:"format,omitempty"`
	StartOffset           string   `yaml:"start_offset,omitempty"           json:"start_offset,omitempty"`
	DLQTopic              string   `yaml:"dlq_topic,omitempty"              json:"dlq_topic,omitempty"`
	MaxDeliveryAttempts   int      `yaml:"max_delivery_attempts,omitempty"  json:"max_delivery_attempts,omitempty"`
	Credentials           string   `yaml:"credentials,omitempty"            json:"credentials,omitempty"`
	SASLMechanism         string   `yaml:"sasl_mechanism,omitempty"         json:"sasl_mechanism,omitempty"`
	SASLUsername          string   `yaml:"sasl_username,omitempty"          json:"sasl_username,omitempty"`
	SASLPassword          string   `yaml:"sasl_password,omitempty"          json:"sasl_password,omitempty"`
	TLSEnabled            bool     `yaml:"tls_enabled,omitempty"            json:"tls_enabled,omitempty"`
	TLSCAFile             string   `yaml:"tls_ca_file,omitempty"            json:"tls_ca_file,omitempty"`
	TLSCertFile           string   `yaml:"tls_cert_file,omitempty"          json:"tls_cert_file,omitempty"`
	TLSKeyFile            string   `yaml:"tls_key_file,omitempty"           json:"tls_key_file,omitempty"`
	TLSKeyPEM             string   `yaml:"tls_key_pem,omitempty"            json:"tls_key_pem,omitempty"`
	TLSInsecureSkipVerify bool     `yaml:"tls_insecure_skip_verify,omitempty" json:"tls_insecure_skip_verify,omitempty"`
}

// EffectiveFormat returns the normalized Kafka payload format (default "lynxdb_v1").
func (k LakeKafkaQueueConfig) EffectiveFormat() string {
	f := strings.ToLower(strings.TrimSpace(k.Format))
	if f == "" {
		return "lynxdb_v1"
	}

	return f
}

// EffectiveStartOffset returns "latest" (default) or "earliest".
func (k LakeKafkaQueueConfig) EffectiveStartOffset() string {
	s := strings.ToLower(strings.TrimSpace(k.StartOffset))
	if s == "" {
		return "latest"
	}

	return s
}

// EffectiveMaxDeliveryAttempts returns the DLQ routing attempt threshold (default 3).
func (k LakeKafkaQueueConfig) EffectiveMaxDeliveryAttempts() int {
	if k.MaxDeliveryAttempts > 0 {
		return k.MaxDeliveryAttempts
	}

	return DefaultLakeMaxDeliveryAttempts
}

// LakeSourceConfig configures the read-only source S3 bucket and prefix.
type LakeSourceConfig struct {
	Bucket          string `yaml:"bucket"                      json:"bucket"`
	Prefix          string `yaml:"prefix,omitempty"            json:"prefix,omitempty"`
	Region          string `yaml:"region,omitempty"            json:"region,omitempty"`
	Endpoint        string `yaml:"endpoint,omitempty"          json:"endpoint,omitempty"`
	ForcePathStyle  bool   `yaml:"force_path_style,omitempty"  json:"force_path_style,omitempty"`
	Anonymous       bool   `yaml:"anonymous,omitempty"         json:"anonymous,omitempty"`
	Credentials     string `yaml:"credentials,omitempty"       json:"credentials,omitempty"`
	AccessKeyID     string `yaml:"access_key_id,omitempty"     json:"access_key_id,omitempty"`
	SecretAccessKey string `yaml:"secret_access_key,omitempty" json:"secret_access_key,omitempty"`
	SessionToken    string `yaml:"session_token,omitempty"     json:"session_token,omitempty"`
}

// LakeSidecarStoreConfig selects either "local" disk or "s3" sidecar storage.
type LakeSidecarStoreConfig struct {
	Type  string                       `yaml:"type"            json:"type"`
	Local *LakeLocalSidecarStoreConfig `yaml:"local,omitempty" json:"local,omitempty"`
	S3    *LakeS3SidecarStoreConfig    `yaml:"s3,omitempty"    json:"s3,omitempty"`
}

// UnmarshalJSON accepts both nested {"type":"s3","s3":{...}} / {"type":"local","local":{...}}
// and flattened {"type":"s3","bucket":...} / {"type":"local","dir":...} payloads.
func (s *LakeSidecarStoreConfig) UnmarshalJSON(data []byte) error {
	type nestedAlias LakeSidecarStoreConfig
	var nested nestedAlias
	if err := json.Unmarshal(data, &nested); err != nil {
		return err
	}
	s.Type = strings.ToLower(strings.TrimSpace(nested.Type))
	s.Local = nested.Local
	s.S3 = nested.S3

	switch s.Type {
	case "local":
		if s.Local == nil {
			var flat LakeLocalSidecarStoreConfig
			if err := json.Unmarshal(data, &flat); err != nil {
				return err
			}
			s.Local = &flat
		}
	case "s3":
		if s.S3 == nil {
			var flat LakeS3SidecarStoreConfig
			if err := json.Unmarshal(data, &flat); err != nil {
				return err
			}
			if flat.Bucket != "" || flat.Prefix != "" || flat.Region != "" || flat.Endpoint != "" || flat.Credentials != "" {
				s.S3 = &flat
			}
		}
	}

	return nil
}

// ResolveLocalDir computes the concrete filesystem directory for a local
// sidecar store, defaulting to <dataDir>/lake_indexes/<indexerName> when dir is
// omitted and <dataDir>/lake_indexes/<dir> when dir is relative.
func (s LakeSidecarStoreConfig) ResolveLocalDir(dataDir, indexerName string) string {
	var raw string
	if s.Local != nil {
		raw = strings.TrimSpace(s.Local.Dir)
	}
	baseRoot := filepath.Join(strings.TrimSpace(dataDir), "lake_indexes")
	if raw == "" {
		return filepath.Clean(filepath.Join(baseRoot, indexerName))
	}
	if filepath.IsAbs(raw) {
		return filepath.Clean(raw)
	}

	return filepath.Clean(filepath.Join(baseRoot, raw))
}

// LakeLocalSidecarStoreConfig configures local NVMe/disk sidecar storage.
type LakeLocalSidecarStoreConfig struct {
	Dir string `yaml:"dir,omitempty" json:"dir,omitempty"`
}

// LakeS3SidecarStoreConfig configures remote S3 shadow-prefix sidecar storage.
type LakeS3SidecarStoreConfig struct {
	Bucket          string `yaml:"bucket"                      json:"bucket"`
	Prefix          string `yaml:"prefix,omitempty"            json:"prefix,omitempty"`
	Region          string `yaml:"region,omitempty"            json:"region,omitempty"`
	Endpoint        string `yaml:"endpoint,omitempty"          json:"endpoint,omitempty"`
	ForcePathStyle  bool   `yaml:"force_path_style,omitempty"  json:"force_path_style,omitempty"`
	Anonymous       bool   `yaml:"anonymous,omitempty"         json:"anonymous,omitempty"`
	Credentials     string `yaml:"credentials,omitempty"       json:"credentials,omitempty"`
	AccessKeyID     string `yaml:"access_key_id,omitempty"     json:"access_key_id,omitempty"`
	SecretAccessKey string `yaml:"secret_access_key,omitempty" json:"secret_access_key,omitempty"`
	SessionToken    string `yaml:"session_token,omitempty"     json:"session_token,omitempty"`
}

// LakeIndexerOptionsConfig configures concurrency, memory, format, and
// manifest durability parameters for a Lake Indexer worker.
type LakeIndexerOptionsConfig struct {
	Workers               int      `yaml:"workers,omitempty"                 json:"workers,omitempty"`
	MaxMemory             ByteSize `yaml:"max_memory,omitempty"              json:"max_memory,omitempty"`
	MaxOverhead           float64  `yaml:"max_overhead,omitempty"            json:"max_overhead,omitempty"`
	VBlockRows            uint32   `yaml:"vblock_rows,omitempty"             json:"vblock_rows,omitempty"`
	Puffin                bool     `yaml:"puffin,omitempty"                  json:"puffin"`
	BinaryAsString        bool     `yaml:"binary_as_string,omitempty"        json:"binary_as_string,omitempty"`
	TimeFields            []string `yaml:"time_fields,omitempty"             json:"time_fields,omitempty"`
	AckMode               string   `yaml:"ack_mode,omitempty"                json:"ack_mode,omitempty"`
	ManifestFlushEvery    int      `yaml:"manifest_flush_every,omitempty"    json:"manifest_flush_every,omitempty"`
	ManifestFlushInterval Duration `yaml:"manifest_flush_interval,omitempty" json:"manifest_flush_interval,omitempty"`
	StaleSourceRetries    int      `yaml:"stale_source_retries,omitempty"    json:"stale_source_retries,omitempty"`
}

// EffectiveWorkers returns the worker pool size (default 8).
func (o LakeIndexerOptionsConfig) EffectiveWorkers() int {
	if o.Workers > 0 {
		return o.Workers
	}

	return DefaultLakeWorkers
}

// EffectiveMaxMemory returns the per-indexer memory cap (default 2gb).
func (o LakeIndexerOptionsConfig) EffectiveMaxMemory() ByteSize {
	if o.MaxMemory > 0 {
		return o.MaxMemory
	}

	return DefaultLakeMaxMemory
}

// EffectiveMaxOverhead returns the maximum sidecar overhead ratio (default 0.055).
func (o LakeIndexerOptionsConfig) EffectiveMaxOverhead() float64 {
	if o.MaxOverhead > 0 {
		return o.MaxOverhead
	}

	return DefaultLakeMaxOverhead
}

// EffectiveVBlockRows returns the target virtual block rows (default 16384).
func (o LakeIndexerOptionsConfig) EffectiveVBlockRows() uint32 {
	if o.VBlockRows > 0 {
		return o.VBlockRows
	}

	return DefaultLakeVBlockRows
}

// EffectiveAckMode returns "manifest" (default) or "sidecar".
func (o LakeIndexerOptionsConfig) EffectiveAckMode() string {
	m := strings.ToLower(strings.TrimSpace(o.AckMode))
	if m == "" {
		return "manifest"
	}

	return m
}

// EffectiveManifestFlushEvery returns the manifest flush batch size (default 64).
func (o LakeIndexerOptionsConfig) EffectiveManifestFlushEvery() int {
	if o.ManifestFlushEvery > 0 {
		return o.ManifestFlushEvery
	}

	return DefaultLakeManifestFlushEvery
}

// EffectiveManifestFlushInterval returns the periodic manifest flush interval (default 10s).
func (o LakeIndexerOptionsConfig) EffectiveManifestFlushInterval() time.Duration {
	if o.ManifestFlushInterval.Duration() > 0 {
		return o.ManifestFlushInterval.Duration()
	}

	return DefaultLakeManifestFlushInterval
}

// EffectiveStaleSourceRetries returns mid-read 412 retries before DLQ (default 2).
func (o LakeIndexerOptionsConfig) EffectiveStaleSourceRetries() int {
	if o.StaleSourceRetries > 0 {
		return o.StaleSourceRetries
	}

	return DefaultLakeStaleSourceRetries
}

// HasSecrets reports whether l holds any non-empty secret value.
func (l *LakeConfig) HasSecrets() bool {
	if l == nil {
		return false
	}
	for _, cred := range l.Credentials {
		if cred.SecretAccessKey != "" || cred.SessionToken != "" || cred.SASLPassword != "" || cred.TLSKeyPEM != "" {
			return true
		}
	}
	for _, idx := range l.Indexers {
		if idx.Source.SecretAccessKey != "" || idx.Source.SessionToken != "" {
			return true
		}
		if idx.Queue.SQS != nil && (idx.Queue.SQS.SecretAccessKey != "" || idx.Queue.SQS.SessionToken != "") {
			return true
		}
		if idx.Queue.Kafka != nil && (idx.Queue.Kafka.SASLPassword != "" || idx.Queue.Kafka.TLSKeyPEM != "") {
			return true
		}
		if idx.SidecarStore.S3 != nil && (idx.SidecarStore.S3.SecretAccessKey != "" || idx.SidecarStore.S3.SessionToken != "") {
			return true
		}
	}

	return false
}

// Redacted returns a deep copy of l with all secret values masked as RedactedSecret.
func (l LakeConfig) Redacted() LakeConfig {
	out := LakeConfig{
		MaxTotalMemory:  l.MaxTotalMemory,
		ShutdownTimeout: l.ShutdownTimeout,
	}
	if len(l.Credentials) > 0 {
		out.Credentials = make(map[string]LakeCredentialConfig, len(l.Credentials))
		for k, v := range l.Credentials {
			out.Credentials[k] = v.Redacted()
		}
	}
	if len(l.Indexers) > 0 {
		out.Indexers = make([]LakeIndexerConfig, len(l.Indexers))
		for i := range l.Indexers {
			out.Indexers[i] = l.Indexers[i].Redacted()
		}
	}

	return out
}

// ExpandEnvInPlace expands ${ENV_VAR} placeholders across credentials and indexers.
func (l *LakeConfig) ExpandEnvInPlace(getenv func(string) string) {
	if l == nil {
		return
	}
	for k, v := range l.Credentials {
		l.Credentials[k] = v.ExpandEnv(getenv)
	}
	for i := range l.Indexers {
		l.Indexers[i] = l.Indexers[i].ExpandEnv(getenv)
	}
}

// ValidLakeIndexerName reports whether name is a valid 1-128 char ASCII
// identifier consisting of letters, digits, '-', or '_'.
func ValidLakeIndexerName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	for i := range len(name) {
		c := name[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '_' || c == '-'
		if !ok {
			return false
		}
	}

	return true
}

func (l *LakeConfig) validate(dataDir string) error {
	if l.MaxTotalMemory < 0 {
		return validationErr("lake", "max_total_memory", l.MaxTotalMemory.String(), "must not be negative")
	}
	if l.ShutdownTimeout.Duration() < 0 {
		return validationErr("lake", "shutdown_timeout", l.ShutdownTimeout.String(), "must not be negative")
	}

	for name, cred := range l.Credentials {
		if strings.TrimSpace(name) == "" {
			return validationErr("lake", "credentials", name, "credential profile name must not be empty")
		}
		if err := validateLakeCredential("lake.credentials."+name, cred); err != nil {
			return err
		}
	}

	seen := make(map[string]struct{}, len(l.Indexers))
	for i := range l.Indexers {
		idx := &l.Indexers[i]
		sec := fmt.Sprintf("lake.indexers[%d]", i)
		if idx.Name != "" {
			sec = "lake.indexers." + idx.Name
		}
		if _, dup := seen[idx.Name]; dup {
			return validationErr("lake", "indexers", idx.Name, fmt.Sprintf("duplicate indexer name %q", idx.Name))
		}
		seen[idx.Name] = struct{}{}
		if err := ValidateLakeIndexer(sec, *idx, l.Credentials, dataDir); err != nil {
			return err
		}
	}

	return nil
}

func validateLakeCredential(section string, cred LakeCredentialConfig) error {
	if (cred.AccessKeyID != "") != (cred.SecretAccessKey != "") {
		return validationErr(section, "access_key_id", "", "access_key_id and secret_access_key must both be set")
	}
	if cred.Anonymous && (cred.AccessKeyID != "" || cred.SecretAccessKey != "") {
		return validationErr(section, "anonymous", "true", "cannot combine anonymous with static AWS credentials")
	}
	mech := strings.ToUpper(strings.TrimSpace(cred.SASLMechanism))
	switch mech {
	case "", "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512":
	default:
		return validationErr(section, "sasl_mechanism", cred.SASLMechanism, "must be PLAIN, SCRAM-SHA-256, or SCRAM-SHA-512")
	}
	if mech != "" && (strings.TrimSpace(cred.SASLUsername) == "" || cred.SASLPassword == "") {
		return validationErr(section, "sasl_username", cred.SASLUsername, "sasl_username and sasl_password are required when sasl_mechanism is set")
	}
	if cred.TLSCertFile != "" && cred.TLSKeyFile == "" && cred.TLSKeyPEM == "" {
		return validationErr(section, "tls_key_file", "", "tls_key_file or tls_key_pem is required when tls_cert_file is set")
	}
	if (cred.TLSKeyFile != "" || cred.TLSKeyPEM != "") && cred.TLSCertFile == "" {
		return validationErr(section, "tls_cert_file", "", "tls_cert_file is required when tls_key_file or tls_key_pem is set")
	}

	return nil
}

// ValidateLakeIndexer validates a single LakeIndexerConfig against known named
// credential profiles and dataDir.
func ValidateLakeIndexer(
	section string,
	idx LakeIndexerConfig,
	creds map[string]LakeCredentialConfig,
	dataDir string,
) error {
	if !ValidLakeIndexerName(idx.Name) {
		return validationErr(section, "name", idx.Name, "must be 1-128 ASCII letters, digits, '-', or '_'")
	}

	checkCredRef := func(subField, ref string) error {
		ref = strings.TrimSpace(ref)
		if ref == "" {
			return nil
		}
		if _, ok := creds[ref]; !ok {
			return validationErr(section, subField, ref, fmt.Sprintf("unknown credential profile %q", ref))
		}

		return nil
	}

	// Queue validation.
	qType := strings.ToLower(strings.TrimSpace(idx.Queue.Type))
	switch qType {
	case "sqs":
		if idx.Queue.Kafka != nil {
			return validationErr(section, "queue.kafka", "", "must not be set when queue.type is sqs")
		}
		if idx.Queue.SQS == nil {
			return validationErr(section, "queue.sqs", "", "is required when queue.type is sqs")
		}
		sq := idx.Queue.SQS
		if strings.TrimSpace(sq.QueueURL) == "" {
			return validationErr(section, "queue.sqs.queue_url", "", "must not be empty")
		}
		if _, ok := ExtractSingleEnvVarRef(sq.QueueURL); !ok {
			u, err := url.Parse(strings.TrimSpace(sq.QueueURL))
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
				return validationErr(section, "queue.sqs.queue_url", sq.QueueURL, "must be a valid http(s):// SQS queue URL")
			}
		}
		if sq.Endpoint != "" {
			if err := validateHTTPURL(section, "queue.sqs.endpoint", sq.Endpoint); err != nil {
				return err
			}
		}
		if err := checkCredRef("queue.sqs.credentials", sq.Credentials); err != nil {
			return err
		}
		if (sq.AccessKeyID != "") != (sq.SecretAccessKey != "") {
			return validationErr(section, "queue.sqs.access_key_id", "", "access_key_id and secret_access_key must both be set")
		}
		if err := validateEventFormat(section, "queue.sqs.format", sq.EffectiveFormat()); err != nil {
			return err
		}
		if sq.WaitTime.Duration() < 0 || sq.WaitTime.Duration() > 20*time.Second {
			return validationErr(section, "queue.sqs.wait_time", sq.WaitTime.String(), "must be between 0s and 20s")
		}
		if sq.VisibilityTimeout.Duration() < 0 {
			return validationErr(section, "queue.sqs.visibility_timeout", sq.VisibilityTimeout.String(), "must not be negative")
		}
		if sq.HeartbeatInterval.Duration() < 0 {
			return validationErr(section, "queue.sqs.heartbeat_interval", sq.HeartbeatInterval.String(), "must not be negative")
		}
		if sq.HeartbeatInterval.Duration() > 0 && sq.HeartbeatInterval.Duration() >= sq.EffectiveVisibilityTimeout() {
			return validationErr(section, "queue.sqs.heartbeat_interval", sq.HeartbeatInterval.String(), "must be less than visibility_timeout")
		}
		if sq.MaxLeaseDuration.Duration() < 0 {
			return validationErr(section, "queue.sqs.max_lease_duration", sq.MaxLeaseDuration.String(), "must not be negative")
		}
		if sq.MaxDeliveryAttempts < 0 {
			return validationErr(section, "queue.sqs.max_delivery_attempts", fmt.Sprintf("%d", sq.MaxDeliveryAttempts), "must not be negative")
		}

	case "kafka":
		if idx.Queue.SQS != nil {
			return validationErr(section, "queue.sqs", "", "must not be set when queue.type is kafka")
		}
		if idx.Queue.Kafka == nil {
			return validationErr(section, "queue.kafka", "", "is required when queue.type is kafka")
		}
		kf := idx.Queue.Kafka
		if len(kf.Brokers) == 0 {
			return validationErr(section, "queue.kafka.brokers", "", "must specify at least one host:port broker")
		}
		for _, b := range kf.Brokers {
			b = strings.TrimSpace(b)
			if b == "" {
				return validationErr(section, "queue.kafka.brokers", b, "broker address must not be empty")
			}
			if _, ok := ExtractSingleEnvVarRef(b); !ok {
				if h, p, err := net.SplitHostPort(b); err != nil || h == "" || p == "" {
					return validationErr(section, "queue.kafka.brokers", b, "must be a valid host:port address")
				}
			}
		}
		if strings.TrimSpace(kf.Topic) == "" {
			return validationErr(section, "queue.kafka.topic", "", "must not be empty")
		}
		if strings.TrimSpace(kf.GroupID) == "" {
			return validationErr(section, "queue.kafka.group_id", "", "must not be empty")
		}
		if err := validateEventFormat(section, "queue.kafka.format", kf.EffectiveFormat()); err != nil {
			return err
		}
		switch kf.EffectiveStartOffset() {
		case "latest", "earliest":
		default:
			return validationErr(section, "queue.kafka.start_offset", kf.StartOffset, "must be latest or earliest")
		}
		if kf.MaxDeliveryAttempts < 0 {
			return validationErr(section, "queue.kafka.max_delivery_attempts", fmt.Sprintf("%d", kf.MaxDeliveryAttempts), "must not be negative")
		}
		if err := checkCredRef("queue.kafka.credentials", kf.Credentials); err != nil {
			return err
		}
		if err := validateLakeCredential(section+".queue.kafka", LakeCredentialConfig{
			SASLMechanism: kf.SASLMechanism,
			SASLUsername:  kf.SASLUsername,
			SASLPassword:  kf.SASLPassword,
			TLSEnabled:    kf.TLSEnabled,
			TLSCAFile:     kf.TLSCAFile,
			TLSCertFile:   kf.TLSCertFile,
			TLSKeyFile:    kf.TLSKeyFile,
			TLSKeyPEM:     kf.TLSKeyPEM,
		}); err != nil {
			return err
		}

	default:
		return validationErr(section, "queue.type", idx.Queue.Type, "must be sqs or kafka")
	}

	// Source validation.
	if strings.TrimSpace(idx.Source.Bucket) == "" {
		return validationErr(section, "source.bucket", "", "must not be empty")
	}
	if idx.Source.Endpoint != "" {
		if err := validateHTTPURL(section, "source.endpoint", idx.Source.Endpoint); err != nil {
			return err
		}
	}
	if err := checkCredRef("source.credentials", idx.Source.Credentials); err != nil {
		return err
	}
	if (idx.Source.AccessKeyID != "") != (idx.Source.SecretAccessKey != "") {
		return validationErr(section, "source.access_key_id", "", "access_key_id and secret_access_key must both be set")
	}

	// SidecarStore validation.
	stType := strings.ToLower(strings.TrimSpace(idx.SidecarStore.Type))
	switch stType {
	case "local":
		if idx.SidecarStore.S3 != nil {
			return validationErr(section, "sidecar_store.s3", "", "must not be set when sidecar_store.type is local")
		}
		rawDir := ""
		if idx.SidecarStore.Local != nil {
			rawDir = strings.TrimSpace(idx.SidecarStore.Local.Dir)
		}
		if strings.HasPrefix(strings.ToLower(rawDir), "file://") {
			return validationErr(section, "sidecar_store.local.dir", rawDir, "must be a filesystem path, not a file:// URI")
		}
		if !filepath.IsAbs(rawDir) && strings.TrimSpace(dataDir) == "" {
			return validationErr(section, "sidecar_store.local.dir", rawDir, "requires an absolute path when data_dir is empty")
		}
		if rawDir != "" && !filepath.IsAbs(rawDir) {
			clean := filepath.Clean(rawDir)
			if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
				return validationErr(section, "sidecar_store.local.dir", rawDir, "relative path must not escape lake_indexes directory")
			}
		}

	case "s3":
		if idx.SidecarStore.Local != nil {
			return validationErr(section, "sidecar_store.local", "", "must not be set when sidecar_store.type is s3")
		}
		if idx.SidecarStore.S3 == nil || strings.TrimSpace(idx.SidecarStore.S3.Bucket) == "" {
			return validationErr(section, "sidecar_store.s3.bucket", "", "is required when sidecar_store.type is s3")
		}
		s3c := idx.SidecarStore.S3
		if s3c.Endpoint != "" {
			if err := validateHTTPURL(section, "sidecar_store.s3.endpoint", s3c.Endpoint); err != nil {
				return err
			}
		}
		if err := checkCredRef("sidecar_store.s3.credentials", s3c.Credentials); err != nil {
			return err
		}
		if (s3c.AccessKeyID != "") != (s3c.SecretAccessKey != "") {
			return validationErr(section, "sidecar_store.s3.access_key_id", "", "access_key_id and secret_access_key must both be set")
		}

	default:
		return validationErr(section, "sidecar_store.type", idx.SidecarStore.Type, "must be local or s3")
	}

	// Options validation.
	o := idx.Options
	if o.Workers < 0 {
		return validationErr(section, "options.workers", fmt.Sprintf("%d", o.Workers), "must not be negative")
	}
	if o.MaxMemory < 0 {
		return validationErr(section, "options.max_memory", o.MaxMemory.String(), "must not be negative")
	}
	if math.IsNaN(o.MaxOverhead) || math.IsInf(o.MaxOverhead, 0) || o.MaxOverhead < 0 || o.MaxOverhead > 1 {
		return validationErr(section, "options.max_overhead", fmt.Sprintf("%g", o.MaxOverhead), "must be in [0, 1]")
	}
	if o.VBlockRows != 0 && (o.VBlockRows < DefaultLakeMinVBlockRows || o.VBlockRows > DefaultLakeMaxVBlockRows) {
		return validationErr(section, "options.vblock_rows", fmt.Sprintf("%d", o.VBlockRows),
			fmt.Sprintf("must be between %d and %d", DefaultLakeMinVBlockRows, DefaultLakeMaxVBlockRows))
	}
	switch o.EffectiveAckMode() {
	case "manifest", "sidecar":
	default:
		return validationErr(section, "options.ack_mode", o.AckMode, "must be manifest or sidecar")
	}
	if o.ManifestFlushEvery < 0 {
		return validationErr(section, "options.manifest_flush_every", fmt.Sprintf("%d", o.ManifestFlushEvery), "must not be negative")
	}
	if o.ManifestFlushInterval.Duration() < 0 {
		return validationErr(section, "options.manifest_flush_interval", o.ManifestFlushInterval.String(), "must not be negative")
	}
	if o.StaleSourceRetries < 0 {
		return validationErr(section, "options.stale_source_retries", fmt.Sprintf("%d", o.StaleSourceRetries), "must not be negative")
	}

	return nil
}

func validateEventFormat(section, field, format string) error {
	switch format {
	case "auto", "aws_eventbridge", "aws_s3_notification", "lynxdb_v1":
		return nil
	default:
		return validationErr(section, field, format, "must be auto, aws_eventbridge, aws_s3_notification, or lynxdb_v1")
	}
}

func validateHTTPURL(section, field, raw string) error {
	if _, ok := ExtractSingleEnvVarRef(raw); ok {
		return nil
	}
	ep := strings.TrimSpace(raw)
	if !strings.Contains(ep, "://") {
		ep = "https://" + ep
	}
	u, err := url.Parse(ep)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.RawQuery != "" || u.Fragment != "" {
		return validationErr(section, field, raw, "must be a valid http(s)://host[:port] URL")
	}

	return nil
}
