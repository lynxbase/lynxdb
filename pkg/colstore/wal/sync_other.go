//go:build !linux && !darwin

package wal

import "os"

func fdatasyncFile(f *os.File) error {
	return f.Sync()
}

func preallocateFile(_ *os.File, _ int64) error {
	return nil
}

func syncDirPath(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
