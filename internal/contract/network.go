package contract

import (
	"fmt"
	"net"
	"net/url"
)

func LocalBind(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("%w: expected loopback host and port", ErrInvalid)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%w: listener requires a numeric loopback address", ErrInvalid)
	}
	return nil
}
func LocalSource(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" {
		return "", fmt.Errorf("%w: mirror URL must be an HTTP loopback origin", ErrInvalid)
	}
	if err := LocalBind(u.Host); err != nil {
		return "", err
	}
	return u.String(), nil
}
