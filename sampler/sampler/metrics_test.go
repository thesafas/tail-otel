package sampler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func scrapeMetrics(t *testing.T, p *Proxy) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	p.MetricsHandler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("content-type = %q", ct)
	}
	return rec.Body.String()
}

func TestMetricsReflectPendingAndDroppedTraces(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Upstream = "http://127.0.0.1:1/v1/traces"
	cfg.DecisionWaitMs = 1000
	cfg.Policy = PolicyConfig{KeepErrors: false, SamplePercent: 0}
	p, err := NewProxy(cfg)
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}
	p.now = func() time.Time { return time.Unix(100, 0) }

	p.ingest([]spanEntry{
		{traceID: "trace-a", span: []byte(`{"traceId":"trace-a"}`)},
		{traceID: "trace-b", span: []byte(`{"traceId":"trace-b"}`)},
	})

	body := scrapeMetrics(t, p)
	for _, want := range []string{
		"tail_otel_spans_received_total 2\n",
		"tail_otel_traces_dropped_total 0\n",
		"tail_otel_pending_traces 2\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}

	p.FlushAll()

	body = scrapeMetrics(t, p)
	for _, want := range []string{
		"tail_otel_pending_traces 0\n",
		"tail_otel_traces_dropped_total 2\n",
		"tail_otel_spans_dropped_total 2\n",
		"tail_otel_spans_kept_total 0\n",
		"tail_otel_forward_errors_total 0\n",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}
}
