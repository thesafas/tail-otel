package sampler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const maxBodyBytes = 4 << 20

// Stats is a snapshot of proxy counters.
type Stats struct {
	ReceivedSpans int64
	KeptSpans     int64
	DroppedSpans  int64
	KeptTraces    int64
	DroppedTraces int64
	ForwardErrors int64
}

// Proxy buffers spans per trace, applies the tail-sampling policy after the
// decision window, and forwards kept traces to the upstream OTLP endpoint.
type Proxy struct {
	cfg      Config
	policy   *Policy
	upstream *url.URL
	client   *http.Client
	wait     time.Duration
	now      func() time.Time

	mu      sync.Mutex
	pending map[string]*pendingTrace
	stats   Stats
}

// NewProxy validates the config and prepares the OTLP/HTTP proxy.
func NewProxy(cfg Config) (*Proxy, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	upstream, err := url.Parse(cfg.Upstream)
	if err != nil {
		return nil, fmt.Errorf("parse upstream: %w", err)
	}
	policy, err := NewPolicy(cfg.Policy)
	if err != nil {
		return nil, fmt.Errorf("policy: %w", err)
	}
	return &Proxy{
		cfg:      cfg,
		policy:   policy,
		upstream: upstream,
		client:   &http.Client{Timeout: 10 * time.Second},
		wait:     time.Duration(cfg.DecisionWaitMs) * time.Millisecond,
		now:      time.Now,
		pending:  make(map[string]*pendingTrace),
	}, nil
}

// Register attaches the OTLP and health endpoints to mux.
func (p *Proxy) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/traces", p.HandleTraces)
	mux.HandleFunc("GET /healthz", p.handleHealth)
}

// Run flushes expired traces until ctx is cancelled. Call FlushAll after the
// HTTP server has drained to handle the final pending traces.
func (p *Proxy) Run(ctx context.Context) {
	interval := p.wait / 2
	if interval < 50*time.Millisecond {
		interval = 50 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.FlushExpired()
		}
	}
}

// FlushExpired decides and forwards traces older than the decision window.
func (p *Proxy) FlushExpired() {
	now := p.now()
	p.mu.Lock()
	var expired []*pendingTrace
	for id, pt := range p.pending {
		if now.Sub(pt.firstSeen) >= p.wait {
			delete(p.pending, id)
			expired = append(expired, pt)
		}
	}
	p.mu.Unlock()
	p.process(expired)
}

// FlushAll decides and forwards every pending trace regardless of age.
func (p *Proxy) FlushAll() {
	p.mu.Lock()
	pending := make([]*pendingTrace, 0, len(p.pending))
	for id, pt := range p.pending {
		delete(p.pending, id)
		pending = append(pending, pt)
	}
	p.mu.Unlock()
	p.process(pending)
}

// Stats returns a consistent snapshot of the counters.
func (p *Proxy) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

func (p *Proxy) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok\n")
}

// HandleTraces accepts an OTLP/HTTP JSON trace export request.
func (p *Proxy) HandleTraces(w http.ResponseWriter, r *http.Request) {
	if ct := r.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(strings.ToLower(ct), "application/json") {
		http.Error(w, "unsupported content type: expected application/json", http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}
	entries, err := parseOTLP(body)
	if err != nil {
		http.Error(w, "invalid OTLP JSON: "+err.Error(), http.StatusBadRequest)
		return
	}
	p.ingest(entries)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "{}")
}

func (p *Proxy) ingest(entries []spanEntry) {
	if len(entries) == 0 {
		return
	}
	now := p.now()
	var evicted []*pendingTrace
	p.mu.Lock()
	for _, e := range entries {
		pt := p.pending[e.traceID]
		if pt == nil {
			if len(p.pending) >= p.cfg.MaxTraces {
				if oldest := p.oldestLocked(); oldest != nil {
					delete(p.pending, oldest.traceID)
					evicted = append(evicted, oldest)
				}
			}
			pt = &pendingTrace{traceID: e.traceID, firstSeen: now}
			p.pending[e.traceID] = pt
		}
		pt.add(e)
		p.stats.ReceivedSpans++
	}
	p.mu.Unlock()
	p.process(evicted)
}

func (p *Proxy) oldestLocked() *pendingTrace {
	var oldest *pendingTrace
	for _, pt := range p.pending {
		if oldest == nil || pt.firstSeen.Before(oldest.firstSeen) ||
			(pt.firstSeen.Equal(oldest.firstSeen) && pt.traceID < oldest.traceID) {
			oldest = pt
		}
	}
	return oldest
}

func (p *Proxy) process(traces []*pendingTrace) {
	if len(traces) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	for _, pt := range traces {
		info := pt.info()
		decision := p.policy.Decide(info)
		p.mu.Lock()
		if decision.Keep {
			p.stats.KeptTraces++
			p.stats.KeptSpans += int64(info.SpanCount)
		} else {
			p.stats.DroppedTraces++
			p.stats.DroppedSpans += int64(info.SpanCount)
		}
		p.mu.Unlock()
		log.Printf("trace %s service=%q spans=%d duration_ms=%d keep=%t reason=%s",
			info.TraceID, info.Service, info.SpanCount, info.DurationNs/int64(time.Millisecond), decision.Keep, decision.Reason)
		if !decision.Keep {
			continue
		}
		payload, err := buildOTLP(pt.spans)
		if err != nil {
			log.Printf("trace %s: encode kept spans: %v", info.TraceID, err)
			continue
		}
		if err := p.forward(ctx, payload); err != nil {
			p.mu.Lock()
			p.stats.ForwardErrors++
			p.mu.Unlock()
			log.Printf("trace %s: forward: %v", info.TraceID, err)
		}
	}
}

func (p *Proxy) forward(ctx context.Context, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.upstream.String(), bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("upstream status %s", resp.Status)
	}
	return nil
}

type pendingTrace struct {
	traceID   string
	firstSeen time.Time
	service   string
	hasError  bool
	minStart  int64
	maxEnd    int64
	spans     []spanEntry
}

func (pt *pendingTrace) add(e spanEntry) {
	pt.spans = append(pt.spans, e)
	if pt.service == "" && e.service != "" {
		pt.service = e.service
	}
	if e.hasError {
		pt.hasError = true
	}
	if e.startNs > 0 && (pt.minStart == 0 || e.startNs < pt.minStart) {
		pt.minStart = e.startNs
	}
	if e.endNs > pt.maxEnd {
		pt.maxEnd = e.endNs
	}
}

func (pt *pendingTrace) info() Trace {
	var dur int64
	if pt.minStart > 0 && pt.maxEnd >= pt.minStart {
		dur = pt.maxEnd - pt.minStart
	}
	return Trace{
		TraceID:    pt.traceID,
		Service:    pt.service,
		HasError:   pt.hasError,
		DurationNs: dur,
		SpanCount:  len(pt.spans),
	}
}

type spanEntry struct {
	resource          json.RawMessage
	resourceSchemaURL string
	scope             json.RawMessage
	scopeSchemaURL    string
	span              json.RawMessage
	traceID           string
	service           string
	hasError          bool
	startNs           int64
	endNs             int64
}

func parseOTLP(body []byte) ([]spanEntry, error) {
	var batch struct {
		ResourceSpans []struct {
			Resource   json.RawMessage `json:"resource"`
			SchemaURL  string          `json:"schemaUrl"`
			ScopeSpans []struct {
				Scope     json.RawMessage   `json:"scope"`
				SchemaURL string            `json:"schemaUrl"`
				Spans     []json.RawMessage `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	if err := json.Unmarshal(body, &batch); err != nil {
		return nil, err
	}
	var entries []spanEntry
	for _, rs := range batch.ResourceSpans {
		service := resourceServiceName(rs.Resource)
		for _, ss := range rs.ScopeSpans {
			for _, raw := range ss.Spans {
				var meta struct {
					TraceID           string          `json:"traceId"`
					StartTimeUnixNano json.RawMessage `json:"startTimeUnixNano"`
					EndTimeUnixNano   json.RawMessage `json:"endTimeUnixNano"`
					Status            json.RawMessage `json:"status"`
				}
				if err := json.Unmarshal(raw, &meta); err != nil {
					return nil, fmt.Errorf("decode span: %w", err)
				}
				if meta.TraceID == "" {
					continue
				}
				start, _ := parseUnixNano(meta.StartTimeUnixNano)
				end, _ := parseUnixNano(meta.EndTimeUnixNano)
				entries = append(entries, spanEntry{
					resource:          rs.Resource,
					resourceSchemaURL: rs.SchemaURL,
					scope:             ss.Scope,
					scopeSchemaURL:    ss.SchemaURL,
					span:              raw,
					traceID:           meta.TraceID,
					service:           service,
					hasError:          isErrorStatus(meta.Status),
					startNs:           start,
					endNs:             end,
				})
			}
		}
	}
	return entries, nil
}

func parseUnixNano(raw json.RawMessage) (int64, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0, nil
	}
	s = strings.Trim(s, `"`)
	return strconv.ParseInt(s, 10, 64)
}

func resourceServiceName(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var res struct {
		Attributes []struct {
			Key   string `json:"key"`
			Value struct {
				StringValue string `json:"stringValue"`
			} `json:"value"`
		} `json:"attributes"`
	}
	if err := json.Unmarshal(raw, &res); err != nil {
		return ""
	}
	for _, a := range res.Attributes {
		if a.Key == "service.name" {
			return a.Value.StringValue
		}
	}
	return ""
}

func isErrorStatus(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var st struct {
		Code json.RawMessage `json:"code"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return false
	}
	code := strings.Trim(strings.TrimSpace(string(st.Code)), `"`)
	return code == "2" || code == "STATUS_CODE_ERROR"
}

type outResource struct {
	Resource   json.RawMessage `json:"resource,omitempty"`
	SchemaURL  string          `json:"schemaUrl,omitempty"`
	ScopeSpans []outScope      `json:"scopeSpans"`
}

type outScope struct {
	Scope     json.RawMessage   `json:"scope,omitempty"`
	SchemaURL string            `json:"schemaUrl,omitempty"`
	Spans     []json.RawMessage `json:"spans"`
}

type outBatch struct {
	ResourceSpans []outResource `json:"resourceSpans"`
}

// buildOTLP rebuilds a minimal OTLP JSON request from the kept spans while
// preserving original resource, scope, and span JSON.
func buildOTLP(entries []spanEntry) ([]byte, error) {
	type resourceGroup struct {
		raw    json.RawMessage
		schema string
		order  []string
		scopes map[string]*outScope
	}
	resources := make(map[string]*resourceGroup)
	var resourceOrder []string
	for _, e := range entries {
		rkey := string(e.resource) + "\x00" + e.resourceSchemaURL
		rg := resources[rkey]
		if rg == nil {
			rg = &resourceGroup{
				raw:    e.resource,
				schema: e.resourceSchemaURL,
				scopes: make(map[string]*outScope),
			}
			resources[rkey] = rg
			resourceOrder = append(resourceOrder, rkey)
		}
		skey := string(e.scope) + "\x00" + e.scopeSchemaURL
		sc := rg.scopes[skey]
		if sc == nil {
			sc = &outScope{Scope: e.scope, SchemaURL: e.scopeSchemaURL}
			rg.scopes[skey] = sc
			rg.order = append(rg.order, skey)
		}
		sc.Spans = append(sc.Spans, e.span)
	}
	batch := outBatch{ResourceSpans: make([]outResource, 0, len(resourceOrder))}
	for _, rkey := range resourceOrder {
		rg := resources[rkey]
		rs := outResource{
			Resource:   rg.raw,
			SchemaURL:  rg.schema,
			ScopeSpans: make([]outScope, 0, len(rg.order)),
		}
		for _, skey := range rg.order {
			rs.ScopeSpans = append(rs.ScopeSpans, *rg.scopes[skey])
		}
		batch.ResourceSpans = append(batch.ResourceSpans, rs)
	}
	return json.Marshal(batch)
}
