package config

import (
	"slices"
	"testing"
	"time"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if cfg.Listen != "localhost:3100" {
		t.Errorf("expected localhost:3100, got %s", cfg.Listen)
	}
	if cfg.Retention != Duration(7*24*time.Hour) {
		t.Errorf("expected 7d, got %v", cfg.Retention)
	}
	if cfg.LogLevel != "info" {
		t.Errorf("expected info, got %s", cfg.LogLevel)
	}
	if cfg.Storage.Partition != Duration(24*time.Hour) {
		t.Errorf("expected 24h partition, got %v", cfg.Storage.Partition)
	}
	if cfg.Storage.FlushInterval != 0 {
		t.Errorf("expected zero flush interval, got %v", cfg.Storage.FlushInterval)
	}
	if want := []string{"_time", "timestamp", "@timestamp", "time", "ts"}; !slices.Equal(cfg.Storage.TimeFields, want) {
		t.Errorf("expected time fields %v, got %v", want, cfg.Storage.TimeFields)
	}
	if cfg.Storage.PartDictionary {
		t.Error("expected no part dictionaries by default")
	}
	if !cfg.Storage.WordIndexOn() || (StorageConfig{}).WordIndexOn() != true {
		t.Error("expected lists of words by default, and in a storage config that leaves them unset")
	}
	if !cfg.Storage.NgramFilterOn() || (StorageConfig{}).NgramFilterOn() != true {
		t.Error("expected n-gram filters by default, and in a storage config that leaves them unset")
	}
	if cfg.Query.MaxConcurrent != defaultMaxConcurrent {
		t.Errorf("expected %d, got %d", defaultMaxConcurrent, cfg.Query.MaxConcurrent)
	}
	if cfg.Ingest.MaxBatchSize != 1000 {
		t.Errorf("expected 1000, got %d", cfg.Ingest.MaxBatchSize)
	}
	if !cfg.Ingest.ESCompat.Enabled {
		t.Error("expected ES compatibility enabled by default")
	}
	if cfg.Ingest.ESCompat.AdvertisedVersion != "8.15.0" {
		t.Errorf("expected advertised ES version 8.15.0, got %q", cfg.Ingest.ESCompat.AdvertisedVersion)
	}
	if cfg.Ingest.ESCompat.ClusterName != "lynxdb" {
		t.Errorf("expected ES cluster name lynxdb, got %q", cfg.Ingest.ESCompat.ClusterName)
	}
	if cfg.Ingest.OTLP.HTTPListen != "" {
		t.Errorf("expected OTLP HTTP listen empty by default, got %q", cfg.Ingest.OTLP.HTTPListen)
	}
	if cfg.Ingest.OTLP.GRPCListen != "" {
		t.Errorf("expected OTLP gRPC listen empty by default, got %q", cfg.Ingest.OTLP.GRPCListen)
	}
	if cfg.Ingest.OTLP.GRPCMaxRecvBytes != 64*MB {
		t.Errorf("expected OTLP gRPC max recv 64mb, got %s", cfg.Ingest.OTLP.GRPCMaxRecvBytes)
	}
	if cfg.Ingest.OTLP.MaxSpanBytes != 16*MB {
		t.Errorf("expected OTLP max span bytes 16mb, got %s", cfg.Ingest.OTLP.MaxSpanBytes)
	}
	if !cfg.Ingest.SplunkHEC.Enabled {
		t.Error("expected Splunk HEC enabled by default")
	}
	if cfg.Ingest.Limits.MaxCompressedBodyBytes != 32*MB {
		t.Errorf("expected compressed body limit 32mb, got %s", cfg.Ingest.Limits.MaxCompressedBodyBytes)
	}
	if cfg.Ingest.Limits.MaxDecompressedBodyBytes != 256*MB {
		t.Errorf("expected decompressed body limit 256mb, got %s", cfg.Ingest.Limits.MaxDecompressedBodyBytes)
	}
	if cfg.HTTP.IdleTimeout != 120*time.Second {
		t.Errorf("expected 120s, got %v", cfg.HTTP.IdleTimeout)
	}
}
