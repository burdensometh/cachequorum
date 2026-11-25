package policy

type Patch struct {
	FreshMS        *int  `json:"fresh_ms,omitempty"`
	StaleMS        *int  `json:"stale_ms,omitempty"`
	ProbeMS        *int  `json:"probe_ms,omitempty"`
	FetchMS        *int  `json:"fetch_ms,omitempty"`
	WaitMS         *int  `json:"wait_ms,omitempty"`
	RetryMS        *int  `json:"retry_ms,omitempty"`
	Quorum         *int  `json:"quorum,omitempty"`
	Workers        *int  `json:"workers,omitempty"`
	Pending        *int  `json:"pending,omitempty"`
	Enabled        *bool `json:"enabled,omitempty"`
	StaleOnError   *bool `json:"stale_on_error,omitempty"`
	Retain         *int  `json:"retain,omitempty"`
	RetireMS       *int  `json:"retire_ms,omitempty"`
	TrimIntervalMS *int  `json:"trim_interval_ms,omitempty"`
}

func (p Patch) Apply(s Settings) Settings {
	assign(&s.FreshMS, p.FreshMS)
	assign(&s.StaleMS, p.StaleMS)
	assign(&s.ProbeMS, p.ProbeMS)
	assign(&s.FetchMS, p.FetchMS)
	assign(&s.WaitMS, p.WaitMS)
	assign(&s.RetryMS, p.RetryMS)
	assign(&s.Quorum, p.Quorum)
	assign(&s.Workers, p.Workers)
	assign(&s.Pending, p.Pending)
	assign(&s.Enabled, p.Enabled)
	assign(&s.StaleOnError, p.StaleOnError)
	assign(&s.Retain, p.Retain)
	assign(&s.RetireMS, p.RetireMS)
	assign(&s.TrimIntervalMS, p.TrimIntervalMS)
	return s
}

type Change struct {
	IfRevision uint64  `json:"if_revision"`
	Note       string  `json:"note"`
	Patch      Patch   `json:"patch"`
	Rules      *[]Rule `json:"rules,omitempty"`
}
type Undo struct {
	IfRevision   uint64 `json:"if_revision"`
	FromRevision uint64 `json:"from_revision"`
	Note         string `json:"note"`
}
