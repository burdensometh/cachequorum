package contract

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func LockDirectory(root string) (func() error, error) {
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(filepath.Join(root, ".owner.lock"), os.O_CREATE|os.O_RDONLY, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			err = fmt.Errorf("%w: directory already in use: %s", ErrConflict, root)
		}
		return nil, err
	}
	return func() error {
		unlock := syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		return errors.Join(unlock, file.Close())
	}, nil
}
