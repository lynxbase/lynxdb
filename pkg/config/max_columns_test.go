package config

import (
	"testing"
)

func TestStorageMaxColumnsValidation(t *testing.T) {
	for _, valid := range []int{0, 256, 8192, 16384, 65536} {
		cfg := DefaultConfig()
		cfg.Storage.MaxColumns = valid
		if err := cfg.Validate(); err != nil {
			t.Errorf("MaxColumns=%d should be valid, got: %v", valid, err)
		}
	}
	for _, invalid := range []int{-1, 1, 255, 65537, 100000} {
		cfg := DefaultConfig()
		cfg.Storage.MaxColumns = invalid
		if err := cfg.Validate(); err == nil {
			t.Errorf("MaxColumns=%d should fail validation, got nil", invalid)
		}
	}
}
