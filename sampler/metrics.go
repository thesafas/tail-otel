package sampler

import (
	"fmt"
	"net/http"
	"strings"
)

// MetricsHandler exposes proxy counters in the Prometheus text exposition
// format. Register it on GET /metrics.
func (p *Proxy) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(p.metricsText()))
	})
}

func (p *Proxy) metricsText() string {
	s := p.Stats()
	p.mu.Lock()
	pending := len(p.pending)
	p.mu.Unlock()

	var b strings.Builder
	writeCounter := func(name, help string, value int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n", name, help)
		fmt.Fprintf(&b, "# TYPE %s counter\n", name)
		fmt.Fprintf(&b, "%s %d\n", name, value)
	}
	writeCounter("tail_otel_spans_received_total", "Spans accepted on /v1/traces.", s.ReceivedSpans)
	writeCounter("tail_otel_spans_kept_total", "Spans forwarded to the upstream collector.", s.KeptSpans)
	writeCounter("tail_otel_spans_dropped_total", "Spans dropped by the sampling policy.", s.DroppedSpans)
	writeCounter("tail_otel_traces_kept_total", "Traces kept by the sampling policy.", s.KeptTraces)
	writeCounter("tail_otel_traces_dropped_total", "Traces dropped by the sampling policy.", s.DroppedTraces)
	writeCounter("tail_otel_forward_errors_total", "Kept traces that failed to forward upstream.", s.ForwardErrors)
	fmt.Fprintf(&b, "# HELP tail_otel_pending_traces Traces buffered in the current decision window.\n")
	fmt.Fprintf(&b, "# TYPE tail_otel_pending_traces gauge\n")
	fmt.Fprintf(&b, "tail_otel_pending_traces %d\n", pending)
	return b.String()
}
