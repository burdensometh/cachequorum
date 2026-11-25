package contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
)

func Atomic(path string, mode os.FileMode, fill func(*os.File) error) error {
	parent := filepath.Dir(path)
	f, err := os.CreateTemp(parent, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := f.Chmod(mode); err != nil {
		return err
	}
	if err := fill(f); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	return nil
}
func WriteJSON(path string, value any) error {
	return Atomic(path, 0600, func(f *os.File) error {
		return json.NewEncoder(f).Encode(value)
	})
}
func ReadJSON(path string, limit int64, value any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	body, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return err
	}
	if int64(len(body)) > limit {
		return fmt.Errorf("%w: %s exceeds %d bytes", ErrLimit, filepath.Base(path), limit)
	}
	return decodeBytes(body, value)
}
func SyncDir(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
func IsMissing(err error) bool { return errors.Is(err, os.ErrNotExist) }
