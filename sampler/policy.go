package sampler

import (
	"fmt"
	"hash/fnv"
	"time"
)

// PolicyConfig describes which traces are kept after the decision window.
type PolicyConfig struct {
	KeepErrors         bool     `json:"keep_errors"`
	AlwaysKeepServices []string `json:"always_keep_services"`
	MinDurationMs      int64    `json:"min_duration_ms"`
	SamplePercent      float64  `json:"sample_percent"`
}

// Policy evaluates completed traces. Rules are checked in order: error,
// always-kept service, latency threshold, then deterministic headroom.
type Policy struct {
	cfg        PolicyConfig
	alwaysKeep map[string]struct{}
}

// NewPolicy validates the policy settings and builds the service lookup set.
func NewPolicy(cfg PolicyConfig) (*Policy, error) {
	if cfg.MinDurationMs < 0 {
		return nil, fmt.Errorf("min_duration_ms must not be negative")
	}
	if cfg.SamplePercent < 0 || cfg.SamplePercent > 100 {
		return nil, fmt.Errorf("sample_percent must be between 0 and 100")
	}
	p := &Policy{
		cfg:        cfg,
		alwaysKeep: make(map[string]struct{}, len(cfg.AlwaysKeepServices)),
	}
	for _, svc := range cfg.AlwaysKeepServices {
		if svc != "" {
			p.alwaysKeep[svc] = struct{}{}
		}
	}
	return p, nil
}

// Trace is the summary used for a keep/drop decision.
type Trace struct {
	TraceID    string
	Service    string
	HasError   bool
	DurationNs int64
	SpanCount  int
}

// Decision is the outcome for one trace and the rule that produced it.
type Decision struct {
	Keep   bool
	Reason string
}

// Decide applies the policy to a completed trace.
func (p *Policy) Decide(t Trace) Decision {
	if p.cfg.KeepErrors && t.HasError {
		return Decision{Keep: true, Reason: "error"}
	}
	if _, ok := p.alwaysKeep[t.Service]; ok {
		return Decision{Keep: true, Reason: "service"}
	}
	if p.cfg.MinDurationMs > 0 && t.DurationNs >= p.cfg.MinDurationMs*int64(time.Millisecond) {
		return Decision{Keep: true, Reason: "latency"}
	}
	if p.cfg.SamplePercent > 0 && traceHashPercent(t.TraceID) < p.cfg.SamplePercent {
		return Decision{Keep: true, Reason: "probabilistic"}
	}
	return Decision{Keep: false, Reason: "default"}
}

// traceHashPercent maps a trace ID to a stable bucket in [0, 100) so that
// independent replicas reach the same decision without coordinating.
func traceHashPercent(traceID string) float64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(traceID))
	return float64(h.Sum64()%10000) / 100
}
