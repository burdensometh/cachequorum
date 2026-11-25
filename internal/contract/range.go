package contract

import (
	"errors"
	"strconv"
	"strings"
)

var ErrRange = errors.New("byte range cannot be satisfied")

type ByteRange struct {
	Start int64
	End   int64
}

func (b ByteRange) Length() int64 {
	return b.End - b.Start + 1
}
func ParseRange(value string, size int64) (ByteRange, error) {
	if !strings.HasPrefix(value, "bytes=") || size <= 0 {
		return ByteRange{}, ErrRange
	}
	left, right, ok := strings.Cut(strings.TrimPrefix(value, "bytes="), "-")
	if !ok {
		return ByteRange{}, ErrRange
	}
	if left == "" {
		suffix, err := decimal(right)
		if err != nil || suffix == 0 {
			return ByteRange{}, ErrRange
		}
		return ByteRange{Start: size - min(size, suffix), End: size - 1}, nil
	}
	start, err := decimal(left)
	if err != nil || start >= size {
		return ByteRange{}, ErrRange
	}
	if right == "" {
		return ByteRange{Start: start, End: size - 1}, nil
	}
	end, err := decimal(right)
	if err != nil || end < start {
		return ByteRange{}, ErrRange
	}
	return ByteRange{Start: start, End: min(end, size-1)}, nil
}
func decimal(s string) (int64, error) {
	for _, c := range []byte(s) {
		if c < '0' || c > '9' {
			return 0, ErrRange
		}
	}
	return strconv.ParseInt(s, 10, 64)
}
