//go:build !linux

package contract

import (
	"fmt"
	"os"
	"path/filepath"
)

func LockDirectory(root string) (func() error, error) {
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock := filepath.Join(root, ".owner")
	if err := os.Mkdir(lock, 0700); err != nil {
		if os.IsExist(err) {
			return nil, fmt.Errorf("%w: directory already in use: %s", ErrConflict, root)
		}
		return nil, err
	}
	return func() error { return os.Remove(lock) }, nil
}
