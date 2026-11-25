package mirror

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/observe"
)

type Server struct {
	name         string
	library      *Library
	profiles     *Profiles
	events       *observe.Events
	metrics      *observe.Metrics
	publishSlots chan struct{}
}

func Serve(name, root string) (http.Handler, error) {
	if !contract.ValidName(name, 32) {
		return nil, fmt.Errorf("%w: invalid mirror name", contract.ErrInvalid)
	}
	library, err := OpenLibrary(root)
	if err != nil {
		return nil, err
	}
	s := &Server{name: name, library: library, profiles: newProfiles(), events: observe.NewEvents(8192),
		metrics: observe.NewMetrics(), publishSlots: make(chan struct{}, 4)}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /control/health", s.health)
	mux.HandleFunc("GET /control/profile", s.getProfile)
	mux.HandleFunc("PUT /control/profile", s.setProfile)
	mux.HandleFunc("GET /control/access", s.access)
	mux.HandleFunc("GET /control/metrics", s.metricSnapshot)
	mux.HandleFunc("GET /control/inventory", s.inventory)
	mux.HandleFunc("PUT /control/artifacts/{key}/{generation}", s.publish)
	mux.HandleFunc("GET /origin/{key}", s.origin)
	return mux, nil
}
func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	contract.JSON(w, 200, map[string]any{"mirror": s.name, "pid": os.Getpid(), "profile_revision": s.profiles.Get().Revision})
}
func (s *Server) getProfile(w http.ResponseWriter, _ *http.Request) {
	contract.JSON(w, 200, s.profiles.Get())
}
func (s *Server) setProfile(w http.ResponseWriter, r *http.Request) {
	var change ProfileChange
	if err := contract.Decode(w, r, 8192, &change); err != nil {
		contract.ReplyError(w, err)
		return
	}
	current, err := s.profiles.Set(change)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	s.events.Add(observe.Event{Kind: "profile", Source: s.name, Outcome: string(current.Current.Mode), Revision: current.Revision})
	contract.JSON(w, 200, current)
}
func (s *Server) access(w http.ResponseWriter, r *http.Request) {
	after, err := contract.OptionalUint(r.URL.Query().Get("after"), 0, ^uint64(0))
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	limit, err := contract.QueryInt(r, "limit", contract.DefaultPage, contract.MaxPage)
	if err != nil || limit == 0 {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	filter := observe.Filter{Kind: r.URL.Query().Get("kind"), Key: r.URL.Query().Get("key")}
	contract.JSON(w, 200, s.events.Page(after, filter, limit))
}
func (s *Server) metricSnapshot(w http.ResponseWriter, _ *http.Request) {
	contract.JSON(w, 200, s.metrics.Snapshot(""))
}
func (s *Server) inventory(w http.ResponseWriter, r *http.Request) {
	limit, err := contract.QueryInt(r, "limit", contract.DefaultPage, contract.MaxPage)
	if err != nil || limit == 0 {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	page, err := s.library.List(r.URL.Query().Get("after"), limit)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	contract.JSON(w, 200, page)
}
func (s *Server) publish(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	g, err := strconv.ParseUint(r.PathValue("generation"), 10, 64)
	if err != nil || r.ContentLength < 0 {
		contract.ReplyError(w, contract.ErrInvalid)
		return
	}
	a := Publication(key, g, r.ContentLength, r.Header.Get(contract.DigestHeader))
	if err := a.Check(); err != nil {
		contract.ReplyError(w, err)
		return
	}
	select {
	case s.publishSlots <- struct{}{}:
		defer func() { <-s.publishSlots }()
	default:
		contract.ReplyError(w, contract.ErrLimit)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, contract.MaxObject+1)
	created, err := s.library.Publish(a, r.Body)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	status := http.StatusOK
	if created {
		s.events.Add(observe.Event{Kind: "publish", Source: s.name, Key: key, Generation: g, Bytes: a.Size})
		status = http.StatusCreated
	}
	latest, body, err := s.library.Read(key, g)
	if err != nil {
		contract.ReplyError(w, err)
		return
	}
	_ = body.Close()
	contract.JSON(w, status, latest)
}
func (s *Server) origin(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	key := r.PathValue("key")
	profile := s.profiles.Get()
	event := observe.Event{Kind: "origin", Key: key, Source: s.name, Revision: profile.Revision, Detail: r.Method}
	defer func() {
		elapsed := time.Since(start)
		event.DurationMS = elapsed.Milliseconds()
		s.events.Add(event)
		s.metrics.Add("mirror", r.Method, event.Outcome, elapsed, event.Bytes)
	}()
	event.Outcome = "cancelled"
	if err := delay(r.Context(), profile.Current.HeaderDelayMS); err != nil {
		return
	}
	if profile.Current.Mode == Outage {
		event.Outcome = "offline"
		contract.ReplyError(w, contract.ErrUnavailable)
		return
	}
	generation, err := contract.OptionalUint(r.URL.Query().Get("generation"), 0, ^uint64(0))
	if err != nil {
		event.Outcome = "invalid"
		contract.ReplyError(w, err)
		return
	}
	a, body, err := s.library.Read(key, generation)
	if err != nil {
		event.Outcome = "unavailable"
		if err == contract.ErrMissing {
			event.Outcome = "missing"
		}
		contract.ReplyError(w, err)
		return
	}
	defer body.Close()
	event.Generation = a.Generation
	if match := r.Header.Get("If-Match"); match != "" && match != a.ETag() {
		event.Outcome = "mismatch"
		contract.Error(w, http.StatusPreconditionFailed, "version-changed", contract.ErrConflict)
		return
	}
	contract.WriteArtifact(w.Header(), a)
	w.Header().Set(contract.MirrorHeader, s.name)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(a.Size, 10))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		event.Outcome = "ok"
		return
	}
	event.Bytes, event.Outcome = transfer(w, r, body, a.Size, profile.Current)
}
func transfer(w http.ResponseWriter, r *http.Request, body io.Reader, size int64, p Profile) (int64, string) {
	if p.BodyDelayMS > 0 || p.ChunkDelayMS > 0 || p.Mode == Truncate {
		if err := http.NewResponseController(w).Flush(); err != nil {
			return 0, "write-error"
		}
	}
	if err := delay(r.Context(), p.BodyDelayMS); err != nil {
		return 0, "cancelled"
	}
	length := size
	if p.Mode == Truncate && size > 0 {
		length = min(size-1, p.CutBytes)
	}
	var n int64
	for n < length {
		if err := delay(r.Context(), p.ChunkDelayMS); err != nil {
			return n, "cancelled"
		}
		m, err := io.CopyN(w, body, min(32<<10, length-n))
		n += m
		if err != nil {
			return n, "write-error"
		}
		if p.ChunkDelayMS > 0 {
			if err := http.NewResponseController(w).Flush(); err != nil {
				return n, "write-error"
			}
		}
	}
	if length < size {
		return n, "truncated"
	}
	return n, "ok"
}
