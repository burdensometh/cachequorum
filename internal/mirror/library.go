package mirror

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"cachequorum/internal/contract"
)

const maxKeys = 4096

type Library struct {
	root string
	mu   sync.Mutex
	keys int
}

func OpenLibrary(root string) (*Library, error) {
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	files, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	l := &Library{root: root}
	for _, file := range files {
		if file.IsDir() && contract.Key(file.Name()) == nil {
			l.keys++
		}
	}
	return l, nil
}
func (l *Library) dir(key string) string  { return filepath.Join(l.root, key) }
func (l *Library) head(key string) string { return filepath.Join(l.dir(key), "current.json") }
func (l *Library) label(key string, generation uint64) string {
	return filepath.Join(l.dir(key), strconv.FormatUint(generation, 10))
}
func (l *Library) metadata(key string, generation uint64) (contract.Artifact, error) {
	path := l.head(key)
	if generation != 0 {
		path = l.label(key, generation) + ".json"
	}
	var out contract.Artifact
	err := contract.ReadJSON(path, 4096, &out)
	if contract.IsMissing(err) {
		return out, contract.ErrMissing
	}
	if err != nil {
		return out, err
	}
	if err := out.Check(); err != nil {
		return out, err
	}
	if out.Key != key || generation != 0 && out.Generation != generation {
		return out, fmt.Errorf("%w: origin metadata identity", contract.ErrCorrupt)
	}
	return out, nil
}
func (l *Library) Read(key string, generation uint64) (contract.Artifact, *os.File, error) {
	if err := contract.Key(key); err != nil {
		return contract.Artifact{}, nil, err
	}
	a, err := l.metadata(key, generation)
	if err != nil {
		return a, nil, err
	}
	f, err := os.Open(l.label(key, a.Generation) + ".blob")
	if contract.IsMissing(err) {
		return a, nil, fmt.Errorf("%w: origin body missing", contract.ErrCorrupt)
	}
	if err != nil {
		return a, nil, err
	}
	info, err := f.Stat()
	if err == nil && (info.Size() != a.Size || !info.Mode().IsRegular()) {
		err = fmt.Errorf("%w: origin body size", contract.ErrCorrupt)
	}
	if err != nil {
		_ = f.Close()
		return a, nil, err
	}
	return a, f, nil
}
func (l *Library) Publish(a contract.Artifact, r io.Reader) (bool, error) {
	if err := a.Check(); err != nil {
		return false, err
	}
	staged, err := os.CreateTemp(l.root, ".upload-")
	if err != nil {
		return false, err
	}
	defer os.Remove(staged.Name())
	defer staged.Close()
	if _, err := a.CopyVerified(staged, r); err != nil {
		return false, err
	}
	if err := staged.Sync(); err != nil {
		return false, err
	}
	if err := staged.Close(); err != nil {
		return false, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	current, err := l.metadata(a.Key, 0)
	if err != nil && err != contract.ErrMissing {
		return false, err
	}
	if current.Generation > a.Generation || current.Generation == a.Generation && !current.SameVersion(a) {
		return false, fmt.Errorf("%w: origin generation already moved", contract.ErrConflict)
	}
	if current.SameVersion(a) {
		return false, nil
	}
	home := l.dir(a.Key)
	if err == contract.ErrMissing {
		if l.keys >= maxKeys {
			return false, fmt.Errorf("%w: mirror key limit", contract.ErrLimit)
		}
		err := os.Mkdir(home, 0700)
		if err != nil && !os.IsExist(err) {
			return false, err
		}
		if err == nil {
			l.keys++
		}
		if err := contract.SyncDir(l.root); err != nil {
			return false, err
		}
	}
	prefix := l.label(a.Key, a.Generation)
	if err := os.Rename(staged.Name(), prefix+".blob"); err != nil {
		return false, err
	}
	if err := contract.WriteJSON(prefix+".json", a); err != nil {
		return false, err
	}
	if err := contract.SyncDir(home); err != nil {
		return false, err
	}
	if err := contract.WriteJSON(l.head(a.Key), a); err != nil {
		return false, err
	}
	return true, contract.SyncDir(home)
}

type Listing struct {
	Items []contract.Artifact `json:"items"`
	Next  string              `json:"next,omitempty"`
}

func (l *Library) List(after string, limit int) (Listing, error) {
	dirs, err := os.ReadDir(l.root)
	result := Listing{Items: make([]contract.Artifact, 0, limit)}
	if err != nil {
		return result, err
	}
	for _, entry := range dirs {
		name := entry.Name()
		if !entry.IsDir() || name <= after || contract.Key(name) != nil {
			continue
		}
		a, err := l.metadata(name, 0)
		if err == contract.ErrMissing {
			continue
		}
		if err != nil {
			return result, err
		}
		if len(result.Items) == limit {
			result.Next = result.Items[limit-1].Key
			break
		}
		result.Items = append(result.Items, a)
	}
	return result, nil
}
func Publication(key string, generation uint64, size int64, digest string) contract.Artifact {
	return contract.Artifact{Key: key, Generation: generation, Digest: digest, Size: size, Published: time.Now().UTC()}
}
