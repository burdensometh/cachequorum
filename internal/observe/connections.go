package observe

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"
)

type ctxKey struct{}
type Connection struct {
	ID       uint64    `json:"id"`
	Peer     string    `json:"peer"`
	Opened   time.Time `json:"opened"`
	Requests uint64    `json:"requests"`
	State    string    `json:"state"`
}
type Connections struct {
	mu     sync.Mutex
	next   uint64
	closed uint64
	total  *Metrics
	active map[net.Conn]*Connection
}
type ConnectionSnapshot struct {
	Opened uint64 `json:"opened"`
	Closed uint64 `json:"closed"`
	Active int    `json:"active"`
	Busy   int    `json:"busy"`
}

func NewConnections(m *Metrics) *Connections {
	return &Connections{total: m, active: make(map[net.Conn]*Connection)}
}
func (c *Connections) Context(ctx context.Context, netConn net.Conn) context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next++
	entry := &Connection{ID: c.next, Peer: netConn.RemoteAddr().String(), Opened: time.Now().UTC(), State: http.StateNew.String()}
	c.active[netConn] = entry
	return context.WithValue(ctx, ctxKey{}, entry)
}
func (c *Connections) State(conn net.Conn, state http.ConnState) {
	c.mu.Lock()
	item := c.active[conn]
	if item == nil {
		c.mu.Unlock()
		return
	}
	item.State = state.String()
	finished := state == http.StateClosed || state == http.StateHijacked
	if finished {
		delete(c.active, conn)
		c.closed++
	}
	c.mu.Unlock()
	if finished {
		c.total.Add("connection", "tcp", state.String(), time.Since(item.Opened), 0)
	}
}
func (c *Connections) Request(ctx context.Context) uint64 {
	item, ok := ctx.Value(ctxKey{}).(*Connection)
	if !ok {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	item.Requests++
	return item.ID
}
func (c *Connections) Snapshot() ConnectionSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := ConnectionSnapshot{Opened: c.next, Closed: c.closed, Active: len(c.active)}
	for _, item := range c.active {
		if item.State == http.StateActive.String() {
			out.Busy++
		}
	}
	return out
}

func (c *Connections) ID(ctx context.Context) uint64 {
	item, _ := ctx.Value(ctxKey{}).(*Connection)
	if item == nil {
		return 0
	}
	return item.ID
}
