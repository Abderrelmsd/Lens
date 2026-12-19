# Lens

Operations-only observability across **all** tenants: logs, traces, metrics, threshold alerts and retention, built on Cistern and Strata.

Use it for the platform team's view ("what is failing, for whom, and when did it start"). It is not a tenant-facing feature and not an audit trail.

## Install

```bash
dotnet add package abderrelmsd.Lens
```

## Quick start

```csharp
services.AddCistern(/* ... */); services.AddStrata(); services.AddMetronome();     // plus AddCisternPostgres in production
services.AddLens(o => { o.ServiceName = "orders-api"; o.LogRetention = TimeSpan.FromDays(30); });
services.AddLensLogging(LogLevel.Warning);       // ILogger output goes to Lens (non-blocking)
services.AddLensTracing();                       // Activity spans go to Lens

ingest.TryRecordMetric(new MetricPoint("http.latency_ms", 42, now, "orders-api") { Tenant = "acme" });

// reads and admin need Bedrock's system context (your superadmin path)
using (tenants.UseSystem())
{
    var errors = await lens.SearchLogsAsync(new LogQuery { Text = "payment", MinLevel = "Error", Tenant = "acme" });
    var trace  = await lens.GetTraceAsync(traceId);
    var series = await lens.QueryMetricAsync(new MetricQuery("http.latency_ms", from, to, TimeSpan.FromMinutes(5), Aggregation.Avg));
    await admin.UpsertRuleAsync(new AlertRule("slow-api", AlertKind.Metric) { Metric = "http.latency_ms", Threshold = 500, Window = TimeSpan.FromMinutes(5), ConsecutiveBreaches = 3 });
}
```

## Access

Every query and admin call throws `LensAccessDeniedException` unless the Bedrock **system context** is active. An ordinary tenant request, or no context at all, can never reach it. `ILensAccessPolicy` lets a product tighten this further (for example with a platform permission), but it cannot go below the default unless you replace the policy on purpose. **Ingestion needs no special access**, because every service must be able to emit telemetry.

## Where the data lives

All telemetry is indexed in one reserved Cistern partition (`_platform` by default). The originating tenant is only a `tenant` keyword field on each record, which is what makes cross-tenant queries possible. Compass is bound to the caller's own tenant, so it can never read this data, and Lens data cannot leak through tenant RLS.

Three collections: `lens-logs` (full-text message and exception; level, service, tenant and trace keywords), `lens-spans` (name; trace, service, tenant; start, duration and status), and `lens-metrics` (name, service, tenant, value, timestamp and kind). Log search uses Strata's query language, and traces are rebuilt by trace id, ordered by start, with a total duration and an error flag.

## Ingestion is lossy by design

`TryLog`, `TryRecordSpan` and `TryRecordMetric` never block the caller. If Cistern's buffer is full, the entry is dropped and counted (`Stats.Dropped`), because observability must not take the application down. The `*Async` variants wait for space when loss is not acceptable. The logging and tracing bridges use the non-blocking path, never forward Lens's or Cistern's own logs (no feedback loop), and resolve Lens lazily so they cannot deadlock the logger factory.

## Metrics

For v1 aggregation happens inside Lens: the search-store contract has no aggregation primitive, so a metric query reads up to `MaxMetricPoints` (newest first) and buckets them (`Avg`, `Sum`, `Min`, `Max`, `Count`), setting `Truncated` when it hit the limit. That is fine for operational windows. Pushing aggregation into the store is the upgrade path if volumes demand it.

## Alerts

A rule compares a metric aggregate, or a count of log entries, against a threshold over a window. Alert state (`Ok` or `Firing`) is kept per rule, so:
- a breach produces **one** notification per incident (plus optional periodic re-notification),
- recovery produces a resolve,
- `ConsecutiveBreaches` debounces flapping,
- `NoDataIsBreach` catches services that went silent.

Transitions publish `lens.alert-fired` and `lens.alert-resolved` on Mesh and call any number of `ILensAlertNotifier`s (email, webhook, pager). A failing notifier is logged and never stops evaluation. Rules and state sit behind `ILensRuleStore` (in-memory by default, seeded from options); implement it to persist them.

## Retention

Two Metronome jobs: `lens:alerts` (every minute) evaluates rules, and `lens:retention` (daily) hard-deletes each stream's data older than its policy. If an `ILensArchiveSink` is registered it receives the documents first, and if it throws that stream is not deleted in that run. Both jobs enter `UseSystem()` explicitly.

## Configuration

Section `Lens`.

| Option | Default | Meaning |
|---|---|---|
| `PlatformTenantId` | `_platform` | The reserved Cistern partition for telemetry |
| `ServiceName` | `app` | Default service name on emitted telemetry |
| `LogRetention` | `30 days` | Log retention |
| `SpanRetention` | `14 days` | Span retention |
| `MetricRetention` | `90 days` | Metric retention |
| `MaxMetricPoints` | `20000` | Points read for one metric query |
| `MaxTraceSpans` | `5000` | Spans read to rebuild a trace |
| `Rules` | empty | Alert rules to seed |

## Depends on

Cistern, Strata, Bedrock, Metronome, Mesh.
