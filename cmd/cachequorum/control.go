package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"cachequorum/internal/contract"
)

type operation struct {
	method string
	path   string
	body   io.Reader
}

func apiCall(args []string, input string) (operation, error) {
	if len(args) == 0 {
		return operation{}, fmt.Errorf("expected an operator command")
	}
	command := args[0]
	rest := args[1:]
	switch command {
	case "status", "usage", "io", "metrics", "policy", "events":
		if len(rest) != 0 || input != "" {
			return operation{}, contract.ErrInvalid
		}
		return operation{method: http.MethodGet, path: "/ops/" + command}, nil
	case "refresh", "inspect":
		if len(rest) != 1 || input != "" || contract.Key(rest[0]) != nil {
			return operation{}, contract.ErrInvalid
		}
		method, path := http.MethodPost, "/ops/refresh/"+rest[0]+"?wait_ms=10000"
		if command == "inspect" {
			method, path = http.MethodGet, "/ops/inspect/"+rest[0]
		}
		return operation{method: method, path: path}, nil
	case "patch", "rollback", "warm", "sweep":
		if len(rest) != 0 || input == "" {
			return operation{}, contract.ErrInvalid
		}
		method, path := http.MethodPost, "/ops/"+command
		if command == "patch" {
			method, path = http.MethodPatch, "/ops/policy"
		}
		if command == "rollback" {
			path = "/ops/policy/rollback"
		}
		b, err := loadRequest(input)
		if err != nil {
			return operation{}, err
		}
		return operation{method: method, path: path, body: bytes.NewReader(b)}, nil
	default:
		return operation{}, fmt.Errorf("unknown operator command %q", command)
	}
}
func loadRequest(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	payload, err := io.ReadAll(io.LimitReader(f, 24577))
	if err != nil {
		return nil, err
	}
	if len(payload) > 24576 || !json.Valid(payload) {
		return nil, fmt.Errorf("%w: expected at most 24 KiB of JSON", contract.ErrInvalid)
	}
	return payload, nil
}
func controlCommand(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("ctl", flag.ContinueOnError)
	flags.SetOutput(out)
	addr := flags.String("at", "", "loopback HTTP origin")
	ready := flags.String("ready-file", "", "read loopback address from listener receipt")
	body := flags.String("json", "", "request body file")
	timeout := flags.Duration("timeout", 15*time.Second, "HTTP request time limit")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *timeout <= 0 || *timeout > time.Minute || (*addr == "") == (*ready == "") {
		return fmt.Errorf("%w: supply one address source and a timeout up to one minute", contract.ErrInvalid)
	}
	if *ready != "" {
		var receipt endpoint
		if err := contract.ReadJSON(*ready, 8192, &receipt); err != nil {
			return err
		}
		*addr = receipt.Address
	}
	base, err := contract.LocalSource(*addr)
	if err != nil {
		return err
	}
	op, err := apiCall(flags.Args(), *body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, op.method, base+op.path, op.body)
	if err != nil {
		return err
	}
	if op.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: *timeout, Transport: &http.Transport{DisableCompression: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if err := writeOutput(out, resp.Body); err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s returned %s", op.method, strings.SplitN(op.path, "?", 2)[0], strconv.Itoa(resp.StatusCode))
	}
	return nil
}
func writeOutput(out io.Writer, r io.Reader) error {
	const limit = 32 << 20
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return err
	}
	if len(data) > limit {
		return contract.ErrLimit
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, bytes.TrimSpace(data), "", "  "); err == nil {
		_, err = fmt.Fprintln(out, pretty.String())
		return err
	}
	_, err = out.Write(data)
	return err
}
