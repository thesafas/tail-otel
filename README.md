# tail-otel

Tail-sampling proxy for OTLP/HTTP (JSON) traces.

Span-level head sampling has to make a keep/drop decision before a trace is
complete. `tail-otel` buffers spans per trace for a short decision window,
then keeps or drops the whole trace using evidence that only exists at the
end: error status, service name, and total duration. Kept spans are
forwarded to an upstream OTLP/HTTP collector; dropped spans stay local.

## How it decides

Rules are evaluated in this order:

1. `keep_errors`: keep traces with any span whose status code is `2` /
   `STATUS_CODE_ERROR`.
2. `always_keep_services`: keep traces whose first non-empty
   `service.name` resource attribute matches the list.
3. `min_duration_ms`: keep traces whose earliest span start to latest span
   end is at least the threshold.
4. `sample_percent`: deterministic keep decision from an FNV-1a hash of the
   trace ID, so replicas make the same choice without coordination.

## Install and run

Requires Go 1.22 or newer.

```sh
go build -o tail-otel .
./tail-otel -config config.json
```

Flags override the config file:

```sh
./tail-otel -config "" -listen :4318 -upstream http://localhost:4317/v1/traces
```

Endpoints:

- `POST /v1/traces` - OTLP/HTTP JSON trace export (`application/json`).
- `GET /healthz` - liveness check.
- `GET /metrics` - Prometheus text exposition of proxy counters.

## Metrics

`GET /metrics` exposes counters for received, kept, and dropped spans and
traces, upstream forward errors, and a `tail_otel_pending_traces` gauge for
the current decision window. Scrape it from Prometheus or the OpenTelemetry
Collector `prometheusreceiver` to watch sampling ratios and buffer pressure.

OTLP/HTTP protobuf payloads are not decoded; point JSON exporters at this
proxy or put an OpenTelemetry Collector with a JSON-capable exporter in
front of it.

## Sample config

```json
{
  "listen": ":4318",
  "upstream": "http://localhost:4318/v1/traces",
  "decision_wait_ms": 2000,
  "max_traces": 50000,
  "policy": {
    "keep_errors": true,
    "always_keep_services": ["checkout", "payments"],
    "min_duration_ms": 500,
    "sample_percent": 5
  }
}
```

`decision_wait_ms` should exceed the p99 trace duration you expect; traces
still open when `max_traces` is reached evict the oldest pending trace early.

## Cost notes

- **Memory**: pending spans are held for `decision_wait_ms`. Worst-case
  buffered spans scale with `max_traces` times trace size; raw resource,
  scope, and span JSON is retained until the decision.
- **Backend cost**: dropping traces before the upstream collector saves
  downstream ingestion, storage, and indexing volume; the proxy still pays
  the ingest network cost once.
- **Request overhead**: each kept trace is forwarded in its own request to
  the upstream URL, which trades a little per-request overhead for per-trace
  decisions.
- **Bounded edge**: a 4 MiB request body limit and a 10 second upstream
  timeout keep a slow collector from blocking a flush indefinitely. Failed
  forwards are counted and logged, not retried.

## Layout

```text
main.go              flags, HTTP server, signal handling
sampler/config.go    JSON config loading and validation
sampler/policy.go    trace summary, rule order, deterministic sampling
sampler/proxy.go     OTLP JSON parsing, pending trace window, forwarding
```

## License

MIT - see [LICENSE](LICENSE).
