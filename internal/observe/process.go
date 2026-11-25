package observe

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"
)

type ProcIO struct {
	RChar               uint64 `json:"rchar"`
	WChar               uint64 `json:"wchar"`
	SysCR               uint64 `json:"syscr"`
	SysCW               uint64 `json:"syscw"`
	ReadBytes           uint64 `json:"read_bytes"`
	WriteBytes          uint64 `json:"write_bytes"`
	CancelledWriteBytes int64  `json:"cancelled_write_bytes"`
}
type Proc struct {
	PID           int               `json:"pid"`
	Sampled       time.Time         `json:"sampled"`
	IO            *ProcIO           `json:"io,omitempty"`
	CPU           *CPU              `json:"cpu,omitempty"`
	OpenFDs       *int              `json:"open_fds,omitempty"`
	ResidentBytes uint64            `json:"resident_bytes,omitempty"`
	Goroutines    int               `json:"goroutines"`
	HeapInUse     uint64            `json:"heap_in_use"`
	Errors        map[string]string `json:"errors,omitempty"`
}
type CPU struct {
	UserTicks   uint64 `json:"user_ticks"`
	SystemTicks uint64 `json:"system_ticks"`
	StartTicks  uint64 `json:"start_ticks"`
	Threads     uint64 `json:"threads"`
}

func readPairs(file string) (map[string]string, error) {
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	values := make(map[string]string)
	scan := bufio.NewScanner(io.LimitReader(f, 64<<10))
	for scan.Scan() {
		key, payload, ok := strings.Cut(scan.Text(), ":")
		if ok {
			values[key] = strings.TrimSpace(payload)
		}
	}
	return values, scan.Err()
}
func readIO() (*ProcIO, error) {
	lines, err := readPairs("/proc/self/io")
	if err != nil {
		return nil, err
	}
	var result ProcIO
	fields := map[string]*uint64{
		"rchar": &result.RChar, "wchar": &result.WChar, "syscr": &result.SysCR,
		"syscw": &result.SysCW, "read_bytes": &result.ReadBytes, "write_bytes": &result.WriteBytes,
	}
	for key, dest := range fields {
		n, err := strconv.ParseUint(lines[key], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", key, err)
		}
		*dest = n
	}
	result.CancelledWriteBytes, err = strconv.ParseInt(lines["cancelled_write_bytes"], 10, 64)
	return &result, err
}
func readCPU() (*CPU, error) {
	payload, err := os.ReadFile("/proc/self/stat")
	if err != nil {
		return nil, err
	}
	end := strings.LastIndexByte(string(payload), ')')
	if end < 0 {
		return nil, fmt.Errorf("process comm terminator missing")
	}
	fields := strings.Fields(string(payload[end+1:]))
	if len(fields) < 20 {
		return nil, fmt.Errorf("stat field count %d", len(fields))
	}
	var c CPU
	for index, ptr := range map[int]*uint64{11: &c.UserTicks, 12: &c.SystemTicks, 17: &c.Threads, 19: &c.StartTicks} {
		n, err := strconv.ParseUint(fields[index], 10, 64)
		if err != nil {
			return nil, err
		}
		*ptr = n
	}
	return &c, nil
}
func readRSS() (uint64, error) {
	lines, err := readPairs("/proc/self/status")
	if err != nil {
		return 0, err
	}
	size := strings.Fields(lines["VmRSS"])
	if len(size) != 2 || size[1] != "kB" {
		return 0, fmt.Errorf("VmRSS not available")
	}
	n, err := strconv.ParseUint(size[0], 10, 64)
	return n * 1024, err
}
func Sample() Proc {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	p := Proc{PID: os.Getpid(), Sampled: time.Now().UTC(), Goroutines: runtime.NumGoroutine(),
		HeapInUse: mem.HeapInuse, Errors: make(map[string]string)}
	if runtime.GOOS != "linux" {
		p.Errors["proc"] = "Linux procfs unavailable"
		return p
	}
	if value, err := readIO(); err != nil {
		p.Errors["io"] = err.Error()
	} else {
		p.IO = value
	}
	if value, err := readCPU(); err != nil {
		p.Errors["stat"] = err.Error()
	} else {
		p.CPU = value
	}
	if value, err := readRSS(); err != nil {
		p.Errors["status"] = err.Error()
	} else {
		p.ResidentBytes = value
	}
	if values, err := os.ReadDir("/proc/self/fd"); err != nil {
		p.Errors["fds"] = err.Error()
	} else {
		count := max(0, len(values)-1)
		p.OpenFDs = &count
	}
	return p
}
