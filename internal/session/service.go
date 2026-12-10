package session

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/disk"
	"cachequorum/internal/mirror"
	"cachequorum/internal/observe"
	"cachequorum/internal/policy"
	"cachequorum/internal/refresh"
)

type Config struct {
	Root        string
	Sources     []mirror.Source
	DiskBytes   int64
	MaxKeys     int
	EventCount  int
	StreamLimit int
}
type Service struct {
	store       *disk.Store
	policy      *policy.Manager
	engine      *refresh.Engine
	metrics     *observe.Metrics
	events      *observe.Events
	connections *observe.Connections
	streamSlots chan struct{}
	verifySlots chan struct{}
	started     time.Time
	cancel      context.CancelFunc
	background  sync.WaitGroup
	stopOnce    sync.Once
	muTrim      sync.Mutex
	trim        TrimState
}

func Open(c Config) (*Service, error) {
	if c.EventCount < 64 || c.EventCount > 65536 || c.StreamLimit < 1 || c.StreamLimit > 256 {
		return nil, contract.ErrInvalid
	}
	if err := os.MkdirAll(c.Root, 0700); err != nil {
		return nil, err
	}
	root, err := filepath.Abs(c.Root)
	if err != nil {
		return nil, err
	}
	store, err := disk.Open(filepath.Join(root, "cache"), c.DiskBytes, c.MaxKeys)
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	started := time.Now()
	manager, err := policy.Open(filepath.Join(root, "policy.json"), len(c.Sources), started)
	if err != nil {
		return nil, fmt.Errorf("open policy: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{store: store, policy: manager, metrics: observe.NewMetrics(), events: observe.NewEvents(c.EventCount),
		streamSlots: make(chan struct{}, c.StreamLimit), verifySlots: make(chan struct{}, 2), started: started, cancel: cancel}
	s.connections = observe.NewConnections(s.metrics)
	s.engine = refresh.New(s.store, s.policy, c.Sources, s.events, s.metrics)
	s.background.Add(1)
	go s.trimLoop(ctx)
	return s, nil
}
func (s *Service) Close() {
	s.stopOnce.Do(func() {
		s.cancel()
		s.engine.Close()
		s.background.Wait()
	})
}
func (s *Service) HTTP() *http.Server {
	return &http.Server{
		Handler: s.routes(), ConnContext: s.connections.Context, ConnState: s.connections.State,
		ReadHeaderTimeout: 4 * time.Second, IdleTimeout: 90 * time.Second,
		MaxHeaderBytes: 24 << 10,
	}
}
func (s *Service) routes() http.Handler {
	read := http.NewServeMux()
	read.HandleFunc("GET /health", s.health)
	read.HandleFunc("GET /v1/artifacts/{key}", s.artifact)
	read.HandleFunc("GET /v1/catalog", s.catalog)
	read.HandleFunc("GET /v1/catalog/{key}", s.keyHistory)
	read.Handle("/ops/", s.ops())
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := s.connections.Request(r.Context())
		w.Header().Set("X-Cq-Connection", fmt.Sprint(id))
		w.Header().Set("X-Cq-Pid", fmt.Sprint(os.Getpid()))
		read.ServeHTTP(w, r)
	})
}
func (s *Service) ops() http.Handler {
	ops := http.NewServeMux()
	ops.HandleFunc("GET /ops/status", s.status)
	ops.HandleFunc("GET /ops/usage", s.usage)
	ops.HandleFunc("GET /ops/io", s.io)
	ops.HandleFunc("GET /ops/events", s.eventPage)
	ops.HandleFunc("GET /ops/window", s.window)
	ops.HandleFunc("POST /ops/revalidate", s.revalidate)
	ops.HandleFunc("POST /ops/scrub", s.scrub)
	ops.HandleFunc("GET /ops/quarantine", s.quarantine)
	ops.HandleFunc("GET /ops/origins", s.compareOrigins)
	ops.HandleFunc("GET /ops/dependencies", s.mirrorHealth)
	ops.HandleFunc("GET /ops/decision/{key}", s.explain)
	ops.HandleFunc("GET /ops/metrics", s.metricPage)
	ops.HandleFunc("GET /ops/backoffs", s.backoffs)
	ops.HandleFunc("GET /ops/policy", s.getPolicy)
	ops.HandleFunc("PATCH /ops/policy", s.patchPolicy)
	ops.HandleFunc("GET /ops/policy/history", s.policyHistory)
	ops.HandleFunc("POST /ops/policy/rollback", s.rollbackPolicy)
	ops.HandleFunc("POST /ops/refresh/{key}", s.refreshOne)
	ops.HandleFunc("POST /ops/warm", s.warm)
	ops.HandleFunc("POST /ops/sweep", s.sweep)
	ops.HandleFunc("GET /ops/inspect/{key}", s.inspect)
	return ops
}
func Listen(addr string) (net.Listener, error) {
	if err := contract.LocalBind(addr); err != nil {
		return nil, err
	}
	return net.Listen("tcp", addr)
}
