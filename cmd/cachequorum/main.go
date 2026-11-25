package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"cachequorum/internal/contract"
	"cachequorum/internal/mirror"
	"cachequorum/internal/session"
)

type sourceFlags []string

func (f *sourceFlags) String() string { return fmt.Sprint([]string(*f)) }
func (f *sourceFlags) Set(value string) error {
	*f = append(*f, value)
	return nil
}

type endpoint struct {
	Name    string    `json:"name"`
	Address string    `json:"address"`
	PID     int       `json:"pid"`
	Started time.Time `json:"started"`
}

func bindOptions(flags *flag.FlagSet) (*string, *string) {
	bind := flags.String("listen", "127.0.0.1:0", "numeric loopback host and TCP port")
	ready := flags.String("ready-file", "", "publish listener metadata atomically to this path")
	return bind, ready
}
func cacheCommand(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("cache", flag.ContinueOnError)
	flags.SetOutput(out)
	bind, ready := bindOptions(flags)
	root := flags.String("root", "", "exclusive directory for policy and cached objects")
	limit := flags.Int64("disk-bytes", 512<<20, "maximum bytes in the cache body pool")
	keys := flags.Int("keys", 8192, "maximum cached keys")
	events := flags.Int("events", 8192, "events retained for diagnostics")
	streams := flags.Int("streams", 64, "concurrent foreground read limit")
	var names sourceFlags
	flags.Var(&names, "source", "independent origin as name=http://127.0.0.1:port (repeat three times)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *root == "" || *keys < 1 || *keys > 65536 {
		return contract.ErrInvalid
	}
	origins, err := mirror.ParseSources(names)
	if err != nil {
		return err
	}
	listener, err := session.Listen(*bind)
	if err != nil {
		return err
	}
	defer listener.Close()
	unlock, err := contract.LockDirectory(*root)
	if err != nil {
		return err
	}
	defer unlock()
	service, err := session.Open(session.Config{
		Root: *root, Sources: origins, DiskBytes: *limit, MaxKeys: *keys, EventCount: *events, StreamLimit: *streams,
	})
	if err != nil {
		return err
	}
	defer service.Close()
	return host(ctx, "cache", *ready, listener, service.HTTP(), out)
}
func mirrorCommand(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("mirror", flag.ContinueOnError)
	flags.SetOutput(out)
	bind, ready := bindOptions(flags)
	root := flags.String("root", "", "exclusive directory for mirror artifacts")
	name := flags.String("name", "", "source label reported on successful reads")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *root == "" {
		return contract.ErrInvalid
	}
	listener, err := session.Listen(*bind)
	if err != nil {
		return err
	}
	defer listener.Close()
	unlock, err := contract.LockDirectory(*root)
	if err != nil {
		return err
	}
	defer unlock()
	app, err := mirror.Serve(*name, *root)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: app, ReadHeaderTimeout: 4 * time.Second, ReadTimeout: 60 * time.Second,
		WriteTimeout: 90 * time.Second, IdleTimeout: 45 * time.Second, MaxHeaderBytes: 24 << 10}
	return host(ctx, *name, *ready, listener, server, out)
}
func host(ctx context.Context, name, ready string, listener net.Listener, server *http.Server, out io.Writer) error {
	if ready != "" {
		if err := os.MkdirAll(filepath.Dir(ready), 0700); err != nil {
			return err
		}
		receipt := endpoint{Name: name, Address: "http://" + listener.Addr().String(), PID: os.Getpid(), Started: time.Now().UTC()}
		if err := contract.WriteJSON(ready, receipt); err != nil {
			return err
		}
	}
	fmt.Fprintf(out, "%s listening at %s pid=%d\n", name, listener.Addr(), os.Getpid())
	result := make(chan error, 1)
	go func() { result <- server.Serve(listener) }()
	select {
	case err := <-result:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		stop, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Shutdown(stop); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}
func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: cachequorum cache|mirror|ctl [flags]")
	}
	switch args[0] {
	case "cache":
		return cacheCommand(ctx, args[1:], out)
	case "mirror":
		return mirrorCommand(ctx, args[1:], out)
	case "ctl":
		return controlCommand(ctx, args[1:], out)
	case "-h", "--help", "help":
		_, err := fmt.Fprintln(out, "usage: cachequorum cache|mirror|ctl [flags]")
		return err
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}
func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
