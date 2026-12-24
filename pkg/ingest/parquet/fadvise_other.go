//go:build !linux

package parquet

import "os"

func fadviseWillNeed(_ *os.File, _, _ int64) {}
