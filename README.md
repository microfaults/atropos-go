# atropos-go

<p align="center">
  <img src="docs/assets/atropos-logo.png" alt="The Atropos logo" width="520">
</p>

atropos-go is the measurement instrument of the faults-lab system. A Go service embeds it with one call, `atropos.Serve`, and gets three things: fault injection driven by rules, OpenTelemetry traces and logs, and the cache-box, which records a service's outbound HTTP responses and later replays them so that a dependency can be frozen during an experiment phase.

The same core also runs out of process. `atroposd` (`cmd/atroposd`) is a per-pod sidecar for services that cannot embed the Go SDK, or that you want to measure without changing their code. `atropos-agent` (`cmd/atropos-agent`) is a per-node DaemonSet that runs resource faults and `tc netem` network faults on the sidecar's behalf.

## Where it fits

faults-lab is five repositories under github.com/microfaults:

- `atropos-go` (this one): the SDK, the sidecar and the node agent.
- `manteion-go`: the control plane, in Go with Postgres. It holds rules and experiments and runs experiment phases.
- `zeus-go`: the load generator. It runs k6 workflows and vegeta attacks when manteion asks.
- `service-beds`: the measured system, a Go port of Google's Online Boutique with atropos embedded.
- `manteion-ui`: a React operator console for manteion.

zeus sends load to the bed. Every atropos instance registers with manteion and then long-polls it for its desired state: rules, active faults, the freeze delay and the replay set. manteion never pushes rules. It dials an instance's advertised address only to read status and cache-box fidelity counters.

An instance with no `MANTEION_URL` runs offline. Tracing, the `/admin/*` endpoints and the cache-box endpoints all work; there is no control plane to sync with.

## Status

Implemented in this tree:

- The `atropos.Serve` embed, `atropos.EgressTransport` for outbound HTTP, and gRPC interceptors in the `grpc` subpackage.
- Inline faults (`latency`, `error`, `hang`), network faults (`latency`, `throttle`, `drip`, `rst`, `blackhole`, `retransmit_delay`, `packet_loss`) and resource faults (`cpu`, `memory`, `disk`, `io`). Which host can run which is in [Faults](#faults).
- The cache-box on egress HTTP, with staged preload, per-phase fidelity counters and drain reports.
- The desired-state protocol with manteion: long-poll, status report, replay-set pull, SSE nudge.
- `atroposd` in explicit and transparent capture modes, and `atropos-agent` with the `burn`, `quota` and `netem` mechanisms.

Not implemented:

- Cache-box on ingress HTTP and on gRPC. The gRPC interceptors run fault checks only.
- Composition rules. Every host skips them and reports them as unsupported.
- An OPA-backed evaluator. `VISION.md` argues for one; there is no code.
- In the sidecar and agent: IPv6 original destinations, `quota` for `io` and `disk`, IPv6 netem targets, netem ingress shaping.

`VISION.md` holds the research agenda behind the cache-box. Files under `docs/plans/` are executed plans kept as history, except `docs/plans/2026-10-30-desired-state-protocol.md`, which is the SDK-manteion contract.

## Requirements and import path

The module targets Go 1.27 (`go 1.27.3` in `go.mod`), and the Dockerfiles under `deploy/` build with `golang:1.27-alpine`.

The module path is `github.com/microfaults/atropos-go`. Require a released version (`go get github.com/microfaults/atropos-go@latest`), or point at a checkout with a `replace` directive or a `go.work` file. Versions up to `v0.1.3` were published under the old path `git.ucsc.edu/microfaults/atropos-go` and cannot be required under the new one.

```go
import (
    "github.com/microfaults/atropos-go"
    atroposgrpc "github.com/microfaults/atropos-go/grpc"
)
```

The gRPC interceptors live in their own package so that an HTTP-only service does not import `google.golang.org/grpc`.

## Embedding

### Serve

```go
func main() {
    ctx := context.Background()

    mux := http.NewServeMux()
    mux.HandleFunc("GET /products", listProducts)

    h, shutdown, err := atropos.Serve(ctx, atropos.Config{
        Service: "productcatalogservice",
        Version: "0.1.0",
        Routes: []atropos.Route{
            {Method: "GET", Path: "/products", Description: "List products"},
        },
        Handler: mux,
    })
    if err != nil {
        log.Fatal(err)
    }
    defer shutdown(ctx)

    http.ListenAndServe(":8080", h)
}
```

`Serve` resolves the instance identity once, initialises OTel for traces and logs, builds the cache-box and its push client around one fidelity registry, composes the rule evaluator with the admin fault slot (rules from manteion always win), connects to manteion, and returns a handler. That handler serves the control surface and passes every other request through the fault and OTel middleware into `Config.Handler`. Call `Serve` once per process, before traffic flows.

A `MANTEION_URL` that is set but unreachable within the init timeout is a startup error. `Serve` does not fall back to offline, because an instrument that looks connected and is not would corrupt an experiment.

`Config` fields. Only `Service` is required.

| Field | Default | Purpose |
|---|---|---|
| `Service` | required | OTel `service.name`, manteion identity, `service` metrics label |
| `Version` | `MANTEION_SERVICE_VERSION` | OTel `service.version` (omitted when empty) and experiment attribution. A value set here wins over the variable. |
| `Environment` | none (`OTEL_RESOURCE_ATTRIBUTES` may supply it) | OTel `deployment.environment.name` |
| `Routes` | none | route inventory published at registration |
| `Handler` | nil | the service's own routes; nil serves the control surface only |
| `ManteionURL` | `MANTEION_URL` | control-plane base URL; empty means offline |
| `InstanceID` | `MANTEION_INSTANCE_ID`, else hostname, else `Service` | the one instance identity, used for registration, cache pushes, drain reports, the fidelity endpoint and OTel `service.instance.id` |
| `NetworkResolver` | nil | maps a network-fault target to a (listen, upstream) pair; without it `host: proxy` network rules are skipped |
| `TracerProvider` | exporters from the `OTEL_*` environment | bring your own provider (tests, custom OTel setups); also turns off the SDK's log exporter, sampler and resource |
| `LoggerProvider` | nil | bring your own logs provider; honoured only together with `TracerProvider` |
| `Logger` | stdout JSON at Info and above, teed into the OTel bridge | SDK logging. A logger you supply is used as is and bypasses the bridge. |

The returned `ShutdownFunc` closes the manteion connection, drains the recorder, flushes the last cache-push batch, then flushes spans and logs. Calling it again is a no-op that returns the first call's error.

If the process environment has `ATROPOS_HOST=sidecar`, `Serve` stays passive: it traces, and it neither registers, evaluates rules nor mounts the control surface. The pod's `atroposd` owns the instrument, so a pod is never instrumented twice.

### Outbound calls

```go
client := &http.Client{
    Transport: atropos.EgressTransport(nil), // nil = http.DefaultTransport
}
```

`EgressTransport` composes OTel client spans, egress fault checks and cache-box record or replay. It resolves the interceptor on every round trip, so a client built before `Serve` runs still picks up what `Serve` installs.

### gRPC

```go
server := grpc.NewServer(
    grpc.UnaryInterceptor(atroposgrpc.UnaryServerInterceptor(atropos.DefaultInterceptor())),
    grpc.StreamInterceptor(atroposgrpc.StreamServerInterceptor(atropos.DefaultInterceptor())),
)
```

`UnaryClientInterceptor` and `StreamClientInterceptor` exist as well. A gRPC service still calls `Serve`, with `Handler: nil`, and mounts the returned handler on an admin port.

### Environment read by Serve

| Variable | Meaning |
|---|---|
| `MANTEION_URL` | control-plane base URL; unset means offline |
| `MANTEION_INSTANCE_ID` | instance identity (see `InstanceID` above) |
| `MANTEION_ADVERTISE_ADDR` | address manteion dials to read status and fidelity. Default: the first non-loopback IPv4 address, which may not be the one manteion can reach. |
| `MANTEION_SERVICE_VERSION` | service version when `Config.Version` is empty |
| `MANTEION_INIT_TIMEOUT` | how long startup waits for manteion, as a Go duration; default `30s` |
| `ATROPOS_HOST` | `sidecar` makes the embed passive |
| `ATROPOS_POD_NAME`, `HOSTNAME` | source of OTel `k8s.pod.name`, in that order |
| `OTEL_*`, `COLLECTOR_SERVICE_ADDR` | telemetry; see [Telemetry](#telemetry) |

## Control surface

`Serve` and `atroposd` mount these paths outside the fault and OTel middleware, so a fault rule cannot delay or fail the instrument's own endpoints.

| Path | Methods | Purpose |
|---|---|---|
| `/metrics` | GET | Prometheus metrics |
| `/atropos/health` | GET | connectivity, rule version and count, host, capture mode; `503` when disconnected |
| `/admin/fault`, `/admin/fault/{id}` | GET, POST, DELETE | arm, inspect and clear admin fault slots |
| `/admin/rules` | GET, POST | inspect or replace the compiled rule set |
| `/admin/cachebox`, `/admin/cachebox/delay` | GET, POST, DELETE | cache-box stats, freeze delay, clear |
| `/cachebox/preload/{begin,chunk,commit,abort}` | POST | staged replay-set preload |
| `/cachebox/fidelity` | GET | per-phase fidelity counters (`experiment_id`, `phase_id` query parameters) |

`docs/swagger.yaml` and `docs/swagger.json` are the generated OpenAPI description of these handlers.

Rules normally arrive from manteion. For local work the same surface does everything by hand:

```bash
# arm one admin fault
curl -X POST localhost:8080/admin/fault \
  -d '{"category":"inline","fault_type":"latency","params":{"delay":"500ms"}}'
curl localhost:8080/admin/fault
curl -X DELETE localhost:8080/admin/fault          # clear all
curl -X DELETE localhost:8080/admin/fault/{id}     # clear one slot

# inspect or replace the rule set (a JSON array of CompiledRule)
curl localhost:8080/admin/rules
curl -X POST localhost:8080/admin/rules -d @rules.json

# cache-box stats, freeze delay, clear
curl localhost:8080/admin/cachebox
curl -X POST localhost:8080/admin/cachebox/delay -d '{"mu":8.5,"sigma":0.3,"seed":42}'
curl -X DELETE localhost:8080/admin/cachebox

curl localhost:8080/atropos/health
curl localhost:8080/metrics
```

`POST /admin/fault` takes `category` (default `inline`), `fault_type`, `params`, and optionally `duration_ms`, `ramp_up_ms`, `ramp_down_ms` and a `network` envelope. A fault that decodes but could never start (a latency with neither delay nor jitter, or ramps that do not fit the duration) is refused with `400` and arms nothing. So is a fault this host cannot execute.

The admin slot is evaluated after the rule set, so an armed admin fault cannot shadow the rules of a running experiment.

`POST /admin/rules` replaces the installed rule set through the same apply path the manteion sync uses, scoped to rules. A rule this host cannot execute is skipped and the answer is still `204`. A rule that does not decode is skipped too, and the answer is `422` naming it; the set that replaced the installed one is the pushed set less the skipped rules.

Both write endpoints are short-lived overrides while the instance is connected. A pushed rule set clears the ETag the instance holds, so the next poll, at most one 30 s hold later, re-applies manteion's desired state. An admin slot is dropped by the next `200` desired-state document that does not name it, or by the fault watchdog after 90 s with default settings. A manual test against a connected instance therefore appears not to stick. Offline, slots persist until deleted and a pushed rule set holds until the next push.

## Faults

A rule names a category, a fault type and parameters. The parameter structs in the `faultparams` package are both the decode contract here and the validation schema manteion imports.

| Category | Types | Runs on |
|---|---|---|
| `inline` | `latency` (`delay`, optional `jitter`), `error` (`status_code` default 500, `message` default `"injected fault"`), `hang` (`duration`) | every host |
| `network`, `host: proxy` | `latency`, `throttle`, `drip`, `rst`, `blackhole`, `retransmit_delay` through a TCP proxy | the in-process host, when `Config.NetworkResolver` is set |
| `network`, `host: inline` | the same toxics, applied to the sidecar's own upstream connections | `atroposd` |
| `network`, netem | `packet_loss`, and `latency` with `mechanism: netem` | `atroposd` whose node agent lists `netem` |
| `resource` | `cpu`, `memory`, `disk`, `io` with `mechanism: burn` (the default) | in-process natively; `atroposd` through the node agent |
| `resource`, `mechanism: quota` | `cpu`, `memory` | `atroposd` through the node agent |

A rule the host cannot execute is skipped on its own; the rest of the set applies. The skip is logged, counted in `atropos_rules_unsupported_total{category}` (compositions under `category="composition"`) and reported to manteion under `unsupported`. A rule that cannot be decoded is skipped, logged and reported under `errors`, and is not counted.

## Cache-box

The cache-box freezes a downstream dependency by replaying recorded responses in place of calls to the real service. The mode comes from the cache-box rule manteion synthesizes for the active experiment phase:

- `passthrough`: forward to the real upstream and record the request and response asynchronously, under the key strategy the rule names.
- `replay`: serve from the installed replay set. A miss is a counted synthetic `503` and never a live call. Failing closed is what makes a frozen phase trustworthy.
- `replay_with_delay`: replay plus a synthetic delay, either drawn from a lognormal fitted by manteion (`freeze_cfg` in the desired state) or the latency observed at record time.

The store is split so that recording cannot evict replay data. An immutable `ReplaySet`, swapped atomically and installed only by a preload commit, serves replays. A bounded `RecordBuffer` absorbs recording. Replay lookups are scoped to the rule's `(experiment_id, phase_id)`; a hit against another phase's set fails closed and is counted. Every drop (recorder backpressure, an oversize response, a failed push) increments a per-phase fidelity counter. When a recording rule leaves the rule set, the instance flushes and sends manteion a drain report, so recording completeness is checked against what manteion received.

Replayed responses carry `X-Atropos-Cache-Key`, `X-Atropos-Cache-Mode` and `X-Atropos-Cache-Latency-Us`; a fail-closed miss carries `X-Atropos-Cache-Miss`. A response larger than 1 MiB streams through unchanged and is counted as a drop under a recording rule.

The cache-box covers egress HTTP only.

## Telemetry

Telemetry follows the standard OTel environment.

Exporters come from the contrib `autoexport` package: `OTEL_TRACES_EXPORTER` and `OTEL_LOGS_EXPORTER` (`otlp` by default, `console`, `none`) and, for `otlp`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_PROTOCOL` (`grpc` or `http/protobuf`) and the other `OTEL_EXPORTER_OTLP_*` variables. `COLLECTOR_SERVICE_ADDR`, and a schemeless `OTEL_EXPORTER_OTLP_ENDPOINT` such as `otel-collector:4317`, mean a gRPC collector unless `OTEL_EXPORTER_OTLP_PROTOCOL` names another protocol. An endpoint that is already a URL is used as it is. With no endpoint configured the OTel default applies, which is http/protobuf to `localhost:4318`, so a bare local run against a gRPC-only collector needs `OTEL_EXPORTER_OTLP_PROTOCOL=grpc`. A malformed `OTEL_*` value fails startup.

The sampler comes from `OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG`. The default is `parentbased_always_on`, so an incoming `traceparent` whose sampled flag is off suppresses that request's spans. Set `OTEL_TRACES_SAMPLER=always_on` to trace every request whatever the caller decided.

The resource on every span and log record carries `service.name` (`Config.Service`), `service.instance.id` (the registration identity, so spans and logs join manteion's instance rows), `service.version` and `deployment.environment.name` when set, `k8s.pod.name` from `ATROPOS_POD_NAME` or else `HOSTNAME`, and `atropos.host` (`in-process` or `sidecar`). These are merged over `OTEL_RESOURCE_ATTRIBUTES`.

Propagators are W3C TraceContext and W3C Baggage. The SDK never drops a baggage member: every member a request arrived with is forwarded on its outbound calls.

The ingress server span takes the name otelhttp gives it. When `Config.Handler` is an `http.ServeMux`, the span is named `METHOD /route` (`GET /product/{id}`) after the pattern that matched, and `http.route` holds the route. Any other handler gets the method alone and no `http.route`; so does the `atroposd` ingress listener, which is a reverse proxy.

Logs are a signal. The default `Config.Logger` writes JSON lines to stdout at Info and above and tees every record, Debug included, into the OTel slog bridge, so the SDK's `*Context` log calls carry the request's `trace_id` and `span_id`. `OTEL_LOGS_EXPORTER=none` turns the export off and leaves stdout.

`OTEL_CONFIG_FILE` switches to the OpenTelemetry declarative configuration file (format `1.0-rc.2`). The file then owns exporters, sampler and resource, and the `OTEL_*` exporter variables are ignored. The SDK adds nothing to the file's resource, so `service.name`, `service.instance.id` and the rest are present only if the file sets them. Its `propagator` and `meter_provider` sections are ignored with a WARN: the propagators above stay, and metrics stay on client_golang and `/metrics`. `OTEL_EXPERIMENTAL_CONFIG_FILE` is rejected.

With a `TracerProvider` of your own, the SDK builds no exporter for traces or logs, applies no sampler or resource and reads no `OTEL_CONFIG_FILE`. Only the propagators are still installed, and shutting the providers down is the host's job.

### Decision events

Every decision the interceptor applies is one `atropos.decision` log event at INFO, emitted through the OTel Logs API on the global logger provider (scope `github.com/microfaults/atropos-go/decision`, so it does not pass through `Config.Logger`) with the context of the request it applied to. The record therefore carries that request's `trace_id` and `span_id`.

`atropos.action` says what was decided: `fault.start`, `fault.join` (a request joined a running background fault) or `cachebox.<action>` with `passthrough`, `replay` or `replay_with_delay`. The other attributes are `atropos.rule.name`, `atropos.reason`, `atropos.fault.id` (the run id; empty for a cache-box action), `atropos.injection_point`, `atropos.experiment.id` and `atropos.phase.id` (from the matched rule's cache-box context, else from the request's experiment baggage), and `atropos.recent.trace_ids`: up to 16 distinct trace ids among the last 256 sampled requests the interceptor evaluated, newest first.

No event is emitted for a sidecar's eager re-arm of a running fault, for a fault that fails to start, or for decisions the control plane makes outside a request (a rule set or fault slot applied from manteion or `/admin/*`).

### Correlation

Every fault run started through the interceptor has an id, `atropos.fault.id`, on its fault span and on the span of each request that started or joined it. A background fault span links the request that triggered it (`atropos.link.kind=trigger`) and up to 16 of the last sampled requests the interceptor saw before it (`recent`, newest first). An eagerly armed fault has only `recent` links. A request that joins a running background fault carries the run id, links the fault span (`fault`) when that span is sampled, and is counted on it as `atropos.fault.joined`. The TraceQL query `{ span.atropos.fault.id = "<id>" }` returns the requests that met a given fault.

Once a cache-box decision whose context names an experiment applies to an outbound HTTP call, the SDK adds the baggage members `atropos.experiment_id` and `atropos.phase_id` to that call, and from there they travel on every further hop. They ride on the call whatever its destination, third-party APIs included. They are opaque ids; strip them at an egress gateway if that matters.

Spans, logs, decision events and metric exemplars join on `trace_id`. A `Config.Logger` the host brings bypasses the bridge, so its lines do not join.

### Metrics

`GET /metrics` exposes:

| Series | Labels |
|---|---|
| `http_server_requests_total`, `http_server_request_duration_seconds` | `method`, `status_code`, `service` |
| `http_client_requests_total`, `http_client_request_duration_seconds` | `method`, `status_code`, `target` |
| `atropos_cachebox_hits_total`, `atropos_cachebox_misses_total`, `atropos_cachebox_records_total` | `service` |
| `atropos_fault_injections_total` | `fault_type`, `injection_point`, `service` |
| `atropos_rules_unsupported_total` | `category`, `service` |
| `atropos_sync_generation` (the generation held) | `service` |
| `atropos_replay_set_state` (1 for the current pull state) | `state`, `service` |
| `atropos_proxy_overhead_seconds`, `atropos_proxy_inflight` (`atroposd` only) | `point` |

The request-duration histograms and the fault and cache-box counters carry `trace_id` and `span_id` exemplars of the sampled span they were recorded under. `/metrics` negotiates OpenMetrics: a scrape that sends `Accept: application/openmetrics-text` gets the exemplars, and other scrapes get the classic text format without them. Before `Serve` runs, the baseline interceptor labels its counters `service=""`.

The Grafana dashboards in `service-beds` query these names, so renaming a series breaks a dashboard without any error here.

## atroposd

`atroposd` hosts the same instrument core as `Serve`, one sidecar per pod. It registers with manteion as one instance, mounts the control surface on its own port (`:16020`), and puts listeners around the app.

In explicit capture mode, the default, the app dials a sidecar port in place of each dependency. The sidecar rewrites `Host` to the real upstream and forwards through the same `EgressTransport` composition, so cache keys, `X-Atropos-*` headers, fail-closed replay and metrics match the in-process host. An optional ingress listener wraps a reverse proxy to the app in the ingress composition.

```bash
ATROPOS_SERVICE=recommendationservice \
MANTEION_URL=http://manteion:8080 \
ATROPOSD_EGRESS=":19090=productcatalogservice:3550" \
atroposd
# the app then uses PRODUCT_CATALOG_SERVICE_ADDR=127.0.0.1:19090
```

The same configuration as YAML, read with `-config` (or from `ATROPOSD_CONFIG`, or from `/etc/atropos/atroposd.yaml` when that file exists). The environment overrides the file. `atroposd -print-config` prints the effective configuration and exits.

```yaml
service: recommendationservice
manteion_url: http://manteion:8080
control_listen: ":16020"
egress:
  - listen: ":19090"
    upstream: productcatalogservice:3550
ingress_listen: ":16006"          # optional
inbound_upstream: 127.0.0.1:8080
routes:
  - {method: GET, path: /recommendations}
```

| Variable | YAML key | Default |
|---|---|---|
| `ATROPOS_SERVICE` | `service` | required |
| `MANTEION_URL` | `manteion_url` | none (offline) |
| `MANTEION_SERVICE_VERSION` | `version` | none |
| `MANTEION_INSTANCE_ID` | `instance_id` | hostname, else service |
| `MANTEION_ADVERTISE_ADDR` | `advertise_addr` | first non-loopback IPv4 plus the control port |
| `ATROPOSD_CONTROL_ADDR` | `control_listen` | `:16020` |
| `ATROPOSD_CAPTURE` | `capture` | `explicit` |
| `ATROPOSD_EGRESS` | `egress` | none; comma-separated `listen=upstream` pairs |
| `ATROPOSD_INGRESS_ADDR` | `ingress_listen` | none; `:16006` in transparent mode when inbound ports are set |
| `ATROPOSD_INBOUND_UPSTREAM` | `inbound_upstream` | `127.0.0.1:8080` |
| `ATROPOSD_EGRESS_ADDR` | `egress_listen` | `:16001` (transparent mode) |
| `ATROPOSD_INBOUND_PORTS` | `inbound_ports` | none |
| `ATROPOSD_RAW_TCP_PORTS` | `raw_tcp_ports` | none |
| `ATROPOSD_APP_HOST` | `app_host` | `127.0.0.1` (transparent mode) |
| `ATROPOSD_CAPTURE_MARKER` | `capture_marker` | `/var/run/atropos/capture.ok` (transparent mode) |
| `ATROPOSD_AGENT_SOCKET` | `agent_socket` | `/var/run/atropos/agent.sock` |
| `ATROPOSD_APP_CONTAINER` | `app_container` | `server` |
| `ATROPOS_POD_UID` | `pod_uid` | none; set it from the downward API |

Two behaviours differ from the in-process host. Network faults with `network.host: inline` run as armed policies on the sidecar's upstream calls: stream toxics shape request or response bytes, and `rst` and `blackhole` are reproduced on the app-facing connection, so the app sees a reset or a hang and no `502`. Background faults arm when their rule applies, except Transient rules; the in-process host arms on the first matching request.

### Transparent capture

`ATROPOSD_CAPTURE=transparent` removes the per-dependency ports. The `atropos-init` container (`NET_ADMIN`, see `deploy/sidecar/init.sh`) installs iptables REDIRECT rules that send the app's outbound TCP to the sidecar's egress port and the declared `ATROPOSD_INBOUND_PORTS` to its ingress port, excluding the sidecar's own uid, loopback and the OTel collector ports. The sidecar recovers each connection's original destination with `SO_ORIGINAL_DST`, keeps the app's `Host` header as the cache key's host, dials the original destination, and relays `ATROPOSD_RAW_TCP_PORTS` (redis, kafka, postgres) at L4 with armed toxics applied.

The sidecar refuses to start, and so to register, unless the init container's capture marker exists. The app container carries `ATROPOS_HOST=sidecar` so an embedded `Serve` stays passive.

`deploy/sidecar/` holds the Dockerfiles, the init script and a kustomize patch for one boutique service; its README has the build commands and the node checks.

## atropos-agent

Resource faults never run inside the sidecar. A per-node `atropos-agent`, a privileged DaemonSet with `hostPID` and the host cgroup filesystem mounted (`deploy/agent/`), runs them inside the app container's cgroup. It listens on a Unix socket that sidecars mount and refuses any request for a pod other than the caller's, which it identifies from the socket peer.

When the socket answers at sidecar start, the sidecar advertises the `resource` capability and delegates every resource rule for `ATROPOSD_APP_CONTAINER` of its pod. Two mechanisms exist:

- `burn` (the default) re-executes the in-process stress code as a child placed in the target cgroup before it starts, sized by the target's own limits.
- `quota` lowers the target's `cpu.max` (cpu) or `memory.high` (memory) by `target_load` of its capacity. The change is journaled before it is written and restored on stop, when the sidecar disconnects, and at agent boot.

A fault lives as long as the sidecar's streaming request to the agent, and its result lands on the sidecar's fault span.

### Netem

The sidecar asks the agent `GET /v1/capabilities` at start. The agent lists `netem` only when `tc` and `nsenter` are on its PATH; an older agent that answers `404` offers `burn` and `quota` only. When `netem` is listed, the sidecar advertises that capability and routes `network/packet_loss` and `network/latency` with `mechanism: netem` to the agent.

The agent applies `tc netem` inside the pod's network namespace, on its egress interface. With a `network.target` it installs a `prio` root with the netem qdisc on band 4 and one `u32` filter per IPv4 address the target resolves to (plus the port when the target names one), so other traffic is untouched. With no target, the netem qdisc is the root and shapes all of the pod's egress, including the sidecar's own control-plane and OTel traffic.

Limits: netem shapes egress only. A pod network namespace carries one netem fault at a time, and a second one gets `409` from the agent. A `hostNetwork` pod is refused with `400`. Netem faults take no ramps. `network.scope` multiplies `loss` and must lie in (0,1], with 0 read as 1; netem latency needs scope 1.

The agent journals each netem fault before its first `tc` command and removes it on stop, when the sidecar disconnects, at agent shutdown and at agent boot. `deploy/agent/README.md` has the k3s verification steps.

## Manteion protocol

The contract is `docs/plans/2026-10-30-desired-state-protocol.md`. In outline, the instance registers with `POST /api/v1/sdk/register`; the answer is the materialized desired state and is applied before the first poll. The loop then keeps the instance on it.

Long-poll. `GET /api/v1/sdk/rules?...&version=<generation held>&wait=30` with `If-None-Match: "<etag held>"`. For a current instance manteion holds the request until the generation changes or 30 s pass. A matching ETag with any other `version` is answered `304` at once. The ETag is the document's content hash and opaque to the SDK; the generation travels in `X-Atropos-Generation` and in the body's `version`.

`200`. The body is the full desired state (`RuleSync`: `rules`, `active_faults`, `freeze_cfg`, `replay_set`). An empty rule set is authoritative: rules are cleared and running background faults stopped. So is an empty `active_faults`, and an absent `freeze_cfg` or `replay_set` clears the delay source or the installed replay set. After applying, the instance reports with `POST /api/v1/sdk/status` and polls again at once. The SDK reads at most 1 MiB of a desired-state body.

`304`. The document is unchanged. The instance adopts the generation in `X-Atropos-Generation` and applies nothing.

Status report. A full snapshot of what the instance holds: applied generation, ETag, `unsupported` rules, `errors`, and the desired replay set with its pull state (`fetching`, `committed` or `failed`). It goes out after every apply and on every replay-set transition. A report that fails to send is re-sent before the next poll and by its own retry (2 s, doubling up to the poll wait).

Cadence. Registration advertises `poll_interval_ms = max(poll interval, hold)`, which is 30 s with the defaults of a 10 s interval and a 30 s hold. A failed poll keeps the stale state and backs off, 60 s at most. The sixth consecutive failure re-registers once, and the first poll that succeeds after failures drops the held generation and ETag and re-registers, so the instance converges on a full document through the register answer. A poll or status report answered `404` means manteion no longer knows the instance; it registers again at once. The SSE `rules_changed` nudge on `GET /api/v1/sdk/events` ends any wait between polls early.

Watchdog. A fault slot that stays unconfirmed for `max(3·max(interval, hold), 30 s)`, 90 s by default, is dropped. A `200` that names the slot, or a `304` for a document that did, re-confirms it. An `/admin/fault` slot is never confirmed.

Freeze. `freeze_cfg.context` scopes the delay source to its `(experiment_id, phase_id)`; replays under another pair keep the entry's observed latency. A `200` whose `freeze_cfg` names the source already installed (same `mu`, `sigma`, `seed` and scope) keeps it, so its sample sequence continues across the documents of a frozen phase.

### Record, drain, pull, replay

1. Record. With a passthrough rule active, entries land in the `RecordBuffer` and stream to manteion (`POST /api/v1/cache/ingest`) in batches. Each batch carries a `batch_seq` that is monotonic over the instance's lifetime and the instance's `epoch` (its start time in unix nanoseconds), so manteion can deduplicate on `(experiment, phase, instance, epoch, batch_seq)` across restarts. A `409 phase_not_recording` answer is terminal: the batch is dropped without a retry, so records flushed after a recording phase stops are lost.
2. Drain. When the rule leaves the rule set, the drain tracker flushes the recorder, settles in-flight batches, then posts a per-pair drain report (recorded, pushed, dropped) to `/api/v1/sdk/cachebox/drain`.
3. Pull. For the isolation phase the desired state carries a `replay_set`: artifact `id`, the `(experiment_id, phase_id)` pair it is installed under, entry `count`, `sha256`, `size_bytes` and `url`. When the `id` differs from the committed one, the instance fetches `GET /api/v1/cache/artifacts/{id}` (NDJSON, one entry per line) in `Range` chunks of at most 4 MiB. A chunk whose request cannot be built or sent, or is answered 5xx, 408 or 429, is retried from the same offset, five requests per chunk at most. The entries are staged through the preload path and committed only when the entry count and the checksum match, which installs the `ReplaySet` atomically. A mismatch or a fetch failure leaves the prior set untouched and reports `failed`. A failed pull is retried on the instance's own timer while the set stays desired (5 s, doubling up to 60 s, each wait spread by ±20 %). A newer `id` supersedes a fetch in flight.
4. Replay. The synthesized replay rule and the delay source freeze the service. Misses fail closed and are counted. manteion reads `GET /cachebox/fidelity?experiment_id=&phase_id=` at phase end for the verdict.

`POST /cachebox/preload/*` and `POST /admin/cachebox/delay` stay mounted for manual use. A delay source pushed by hand lasts until the next `200` without `freeze_cfg`.

## Build and test

```bash
gofmt -l .                      # prints nothing when the tree is formatted
go vet ./...
go build ./...                  # also: make build
go test -count=1 ./...          # make test runs go test ./...
go test -race -count=1 ./...
```

`make openapi` regenerates `docs/swagger.yaml` and `docs/swagger.json` from the handler annotations; `make openapi-check` regenerates and fails if the result differs from what is committed. Both need `swag` v2.0.0-rc6 built with Go 1.27 (`go install github.com/swaggo/swag/v2/cmd/swag@v2.0.0-rc6`) and python3 with PyYAML. A handler change needs the regenerated spec in the same commit; `docs/openapi-conventions.md` has the annotation rules.

Images:

```bash
docker build -f deploy/sidecar/Dockerfile      -t atroposd:dev .
docker build -f deploy/sidecar/Dockerfile.init -t atropos-init:dev deploy/sidecar
```

`deploy/agent/README.md` covers the agent image and DaemonSet.

## Continuous integration and releases

The workflows run on [Blacksmith](https://www.blacksmith.sh) runners.

| Workflow | Runs on | What it does |
|---|---|---|
| `ci.yml` | every pull request, every push to `develop` | the checks, on arm64 |
| `ci-x64.yml` | a pull request labelled `ci:x64`, or started by hand | the same checks, on x64 |
| `release-preview.yml` | a pull request into `main` | prints the version the merge will release; fails until `CHANGELOG.md` has its section |
| `release.yml` | every push to `main` | the checks, three images, a tag and a GitHub release |

The checks live in `checks.yml`:

- `verify`: gofmt, `go vet`, `go build`, `go test`, and the release scripts' own tests.
- `race`: `go test -race`.
- `openapi`: `make openapi-check`.
- `downstream`: checks out manteion-go beside this tree and runs `go build` and `go vet` there, so a change that breaks the control plane's build fails here. It does not run manteion's tests.
- `image` and `images`: build the sidecar, init and agent Dockerfiles and push nothing; `images` is the one result for the three builds. Both are skipped for pull requests from forks because the builds write to a shared layer cache.

Actions are pinned by commit and Dependabot proposes updates for them, for Go modules and for the Dockerfiles' base images.

### Releases

A merge into `main` releases a version. The label on the merged pull request picks it:

| Label | Bump | Example |
|---|---|---|
| none | minor | `v0.3.1` to `v0.4.0` |
| `release:major` | major | `v0.3.1` to `v1.0.0` |
| `release:patch` | patch | `v0.3.1` to `v0.3.2` |
| `release:skip` | nothing is released | |

A release pushes `atroposd`, `atropos-init` and `atropos-agent` for linux/amd64 to `ghcr.io/microfaults/atropos-go/<name>`, tagged with the version and `latest`, then creates the git tag and a GitHub release whose notes start with the version's `CHANGELOG.md` section.

Before the merge, rename `## Unreleased` in `CHANGELOG.md` to `## vX.Y.Z`; `release-preview.yml` names the version and fails until that section exists.

Tags are permanent. The Go module proxy keeps the first copy of a version it sees, so a bad release is followed by a patch release and its tag stays where it is. A release from `v2` on also needs the module path to end in `/v2`; the release stops if it does not.

## Layout

| Path | Contents |
|---|---|
| `atropos.go`, `serve.go`, `middleware.go`, `types.go` | the root package: the in-process host and the exported wire-type aliases |
| `grpc/` | gRPC server and client interceptors |
| `faultparams/` | fault parameter structs, shared with manteion |
| `internal/instrument` | the core every host builds: `Core`, `ControlSurface`, the manteion client, rule decoders, admin handlers, telemetry |
| `internal/wire` | JSON wire shapes, re-exported by `types.go` |
| `internal/interceptor`, `internal/evaluator` | rule evaluation, decisions, the fault registry |
| `internal/cachebox` | replay set, record buffer, preload store, fidelity registry, recorder |
| `internal/fault` | `inline/`, `network/` and `resource/` fault implementations |
| `internal/trace`, `internal/metrics` | OTel attributes and decision events; Prometheus series |
| `internal/atroposd`, `internal/proxy` | the sidecar host and its listeners |
| `internal/agent` | the node agent |
| `cmd/atroposd`, `cmd/atropos-agent` | the two binaries |
| `deploy/sidecar`, `deploy/agent` | Dockerfiles, manifests and deployment notes |

`types.go` aliases `internal/wire`, and manteion imports those types and `faultparams` directly. A change to a wire shape or to a parameter struct is a change to manteion's build and to the faults its catalog accepts.
