package contract

import "testing"

func TestRangesProtectArtifactBounds(t *testing.T) {
	tests := []struct {
		name       string
		size       int64
		rangeText  string
		start, end int64
		invalid    bool
	}{
		{"at end", 80, "bytes=79-", 79, 79, false},
		{"oversize suffix", 80, "bytes=-90", 0, 79, false},
		{"clip end", 80, "bytes=70-99", 70, 79, false},
		{"empty file", 0, "bytes=0-", 0, 0, true},
		{"overflow", 80, "bytes=999999999999999999999-", 0, 0, true},
		{"multiple", 80, "bytes=1-2,3-4", 0, 0, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := ParseRange(tc.rangeText, tc.size)
			if tc.invalid {
				if err == nil {
					t.Fatalf("accepted %v", r)
				}
				return
			}
			if err != nil || r.Start != tc.start || r.End != tc.end {
				t.Fatalf("range: %v %v", r, err)
			}
		})
	}
}

func TestWeakAndStrongConditions(t *testing.T) {
	const tag = "\"current\""
	if !MatchETag("W/"+tag, tag) || StrongMatch("W/"+tag, tag) {
		t.Fatal("weak and strong conditions differ")
	}
	if !StrongMatch("\"old\", "+tag, tag) {
		t.Fatal("matches one current strong tag")
	}
}
