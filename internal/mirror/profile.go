package mirror

import (
	"context"
	"fmt"
	"sync"
	"time"

	"cachequorum/internal/contract"
)

type Mode string

const (
	Ready    Mode = "ready"
	Outage   Mode = "offline"
	Truncate Mode = "truncate"
)

type Profile struct {
	Mode          Mode  `json:"mode"`
	HeaderDelayMS int   `json:"header_delay_ms"`
	BodyDelayMS   int   `json:"body_delay_ms"`
	ChunkDelayMS  int   `json:"chunk_delay_ms"`
	CutBytes      int64 `json:"cut_bytes"`
}

func (p Profile) Check() error {
	switch p.Mode {
	case Ready, Outage, Truncate:
	default:
		return fmt.Errorf("%w: invalid mirror mode", contract.ErrInvalid)
	}
	for _, v := range []int{p.HeaderDelayMS, p.BodyDelayMS, p.ChunkDelayMS} {
		if v < 0 || v > 30000 {
			return fmt.Errorf("%w: invalid delay", contract.ErrInvalid)
		}
	}
	if p.CutBytes < 0 || p.CutBytes > contract.MaxObject {
		return fmt.Errorf("%w: invalid cut size", contract.ErrInvalid)
	}
	return nil
}

type ProfileReceipt struct {
	Revision uint64    `json:"revision"`
	Current  Profile   `json:"profile"`
	Changed  time.Time `json:"changed"`
}
type ProfileChange struct {
	IfRevision uint64  `json:"if_revision"`
	Profile    Profile `json:"profile"`
}
type Profiles struct {
	mu    sync.RWMutex
	state ProfileReceipt
}

func newProfiles() *Profiles {
	return &Profiles{state: ProfileReceipt{Revision: 1, Current: Profile{Mode: Ready}, Changed: time.Now().UTC()}}
}
func (p *Profiles) Get() ProfileReceipt {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.state
}
func (p *Profiles) Set(change ProfileChange) (ProfileReceipt, error) {
	if err := change.Profile.Check(); err != nil {
		return ProfileReceipt{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if change.IfRevision != p.state.Revision {
		return p.state, fmt.Errorf("%w: current mirror profile revision %d", contract.ErrConflict, p.state.Revision)
	}
	p.state = ProfileReceipt{Revision: p.state.Revision + 1, Current: change.Profile, Changed: time.Now().UTC()}
	return p.state, nil
}
func delay(ctx context.Context, ms int) error {
	if ms == 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
