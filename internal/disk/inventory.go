package disk

import (
	"os"
	"sort"
	"strings"

	"cachequorum/internal/contract"
)

type Usage struct {
	Keys           int   `json:"keys"`
	Versions       int   `json:"versions"`
	Objects        int   `json:"objects"`
	Bytes          int64 `json:"bytes"`
	Limit          int64 `json:"limit"`
	Reclaimable    int64 `json:"reclaimable"`
	Quarantined    int   `json:"quarantined"`
	OpenReaders    int   `json:"open_readers"`
	MissingCurrent int   `json:"missing_current"`
}
type Entry struct {
	Key         string           `json:"key"`
	Current     contract.Version `json:"current"`
	Versions    int              `json:"versions"`
	BodyPresent bool             `json:"body_present"`
}
type EntryPage struct {
	Items []Entry `json:"items"`
	Next  string  `json:"next,omitempty"`
}

func (s *Store) scanObjects() (map[string]int64, error) {
	entries, err := os.ReadDir(s.objects())
	if err != nil {
		return nil, err
	}
	result := make(map[string]int64, len(entries))
	for _, entry := range entries {
		digest := strings.TrimSuffix(entry.Name(), ".blob")
		if entry.Name() != digest+".blob" || !contract.ValidDigest(digest) || !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if contract.IsMissing(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		result[digest] = info.Size()
	}
	return result, nil
}
func totalBytes(objects map[string]int64) int64 {
	var total int64
	for _, size := range objects {
		total += size
	}
	return total
}
func (s *Store) roots() map[string]struct{} {
	live := make(map[string]struct{})
	for _, state := range s.keys {
		for _, v := range state.versions {
			live[v.Digest] = struct{}{}
		}
	}
	for digest := range s.pinned {
		live[digest] = struct{}{}
	}
	return live
}
func (s *Store) Usage() (Usage, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	objects, err := s.scanObjects()
	if err != nil {
		return Usage{}, err
	}
	u := Usage{Keys: len(s.keys), Objects: len(objects), Bytes: totalBytes(objects),
		Limit: s.maxBytes, Quarantined: len(s.quarantine)}
	live := s.roots()
	for digest, size := range objects {
		if _, ok := live[digest]; !ok {
			u.Reclaimable += size
		}
	}
	for _, state := range s.keys {
		u.Versions += len(state.versions)
		size, ok := objects[state.current.Digest]
		if !ok || size != state.current.Size {
			u.MissingCurrent++
		}
	}
	for _, readers := range s.readers {
		u.OpenReaders += readers
	}
	return u, nil
}
func (s *Store) Page(after, prefix string, limit int) EntryPage {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.keys))
	for name := range s.keys {
		if name > after && strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	p := EntryPage{Items: make([]Entry, 0, min(limit, len(names)))}
	if len(names) > limit {
		p.Next = names[limit-1]
		names = names[:limit]
	}
	for _, name := range names {
		state := s.keys[name]
		p.Items = append(p.Items, Entry{Key: name, Current: state.current.Clone(), Versions: len(state.versions), BodyPresent: s.present(state.current.Artifact)})
	}
	return p
}
func (s *Store) History(key string, before uint64, limit int) []contract.Version {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := make([]contract.Version, 0)
	state := s.keys[key]
	if state == nil {
		return items
	}
	for g, v := range state.versions {
		if before == 0 || g < before {
			items = append(items, v.Clone())
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Generation > items[j].Generation })
	return items[:min(limit, len(items))]
}
