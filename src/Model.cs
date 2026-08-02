using Mesh;

namespace Lens;

public static class LensStreams
{
    public const string Logs = "lens-logs";
    public const string Spans = "lens-spans";
    public const string Metrics = "lens-metrics";
}

/// <param name="Tenant">The tenant the entry relates to (null for platform-level events). Lens itself is cross-tenant; this is just data.</param>
public sealed record LogEntry(DateTimeOffset Timestamp, string Level, string Message, string Service)
{
    public string? Tenant { get; init; }
    public string? TraceId { get; init; }
    public string? SpanId { get; init; }
    public string? Exception { get; init; }
    public IReadOnlyDictionary<string, string>? Attributes { get; init; }
}

public sealed record SpanRecord(string TraceId, string SpanId, string? ParentSpanId, string Name, string Service, DateTimeOffset Start, TimeSpan Duration, bool Error = false)
{
    public string? Tenant { get; init; }
    public IReadOnlyDictionary<string, string>? Attributes { get; init; }
}

public enum MetricKind { Gauge, Counter }

public sealed record MetricPoint(string Name, double Value, DateTimeOffset Timestamp, string Service)
{
    public MetricKind Kind { get; init; }
    public string? Tenant { get; init; }
    public IReadOnlyDictionary<string, string>? Tags { get; init; }
}

public enum Aggregation { Avg, Sum, Min, Max, Count }
public enum Comparison { Gt, Gte, Lt, Lte }

public sealed record LogQuery
{
    public string? Text { get; init; }
    /// <summary>Trace, Debug, Information, Warning, Error or Critical: entries at this level or above.</summary>
    public string? MinLevel { get; init; }
    public string? Service { get; init; }
    public string? Tenant { get; init; }
    public string? TraceId { get; init; }
    public DateTimeOffset? From { get; init; }
    public DateTimeOffset? To { get; init; }
    public int Page { get; init; } = 1;
    public int PageSize { get; init; } = 50;
}

public sealed record LogPage(long Total, IReadOnlyList<LogEntry> Entries, int Page, int PageSize);

public sealed record TraceView(string TraceId, IReadOnlyList<SpanRecord> Spans, TimeSpan Duration, bool HasErrors);

public sealed record MetricQuery(string Name, DateTimeOffset From, DateTimeOffset To, TimeSpan Bucket, Aggregation Aggregation = Aggregation.Avg)
{
    public string? Service { get; init; }
    public string? Tenant { get; init; }
}

public sealed record MetricBucket(DateTimeOffset Start, double Value, int Count);

/// <param name="Truncated">More points matched than <see cref="LensOptions.MaxMetricPoints"/>; the series covers the newest ones only.</param>
public sealed record MetricSeries(string Name, IReadOnlyList<MetricBucket> Buckets, bool Truncated);

public enum AlertKind { Metric, LogCount }

/// <summary>A threshold rule over recently ingested data: the aggregate of a metric (or the number of matching log entries) over <see cref="Window"/> compared to <see cref="Threshold"/>.</summary>
public sealed record AlertRule(string Name, AlertKind Kind)
{
    public string? Metric { get; init; }
    public Aggregation Aggregation { get; init; } = Aggregation.Avg;
    public string? Text { get; init; }
    public string? MinLevel { get; init; }
    public string? Service { get; init; }
    public string? Tenant { get; init; }
    public TimeSpan Window { get; init; } = TimeSpan.FromMinutes(5);
    public Comparison Comparison { get; init; } = Comparison.Gt;
    public double Threshold { get; init; }
    /// <summary>Evaluations in a row that must breach before the alert fires (debounce).</summary>
    public int ConsecutiveBreaches { get; init; } = 1;
    /// <summary>While firing, notify again after this long; null = notify once per incident.</summary>
    public TimeSpan? RenotifyAfter { get; init; }
    /// <summary>A metric with no points in the window counts as breaching (a dead service reports nothing).</summary>
    public bool NoDataIsBreach { get; init; }
    public string Severity { get; init; } = "warning";
    public bool Enabled { get; init; } = true;
}

public enum AlertStatus { Ok, Firing }

public sealed record AlertState(string Rule, AlertStatus Status, DateTimeOffset Since, double? LastValue, int Breaches, DateTimeOffset LastEvaluated, DateTimeOffset? LastNotified);

public sealed record AlertNotification(AlertRule Rule, AlertStatus Status, double? Value, DateTimeOffset At, bool Renotification);

[EventName("lens.alert-fired")]
public sealed record AlertFired(string Rule, string Severity, double? Value, double Threshold, DateTimeOffset At);

[EventName("lens.alert-resolved")]
public sealed record AlertResolved(string Rule, string Severity, double? Value, DateTimeOffset At);

public class LensException(string message) : Exception(message);
/// <summary>Lens is cross-tenant and ops-only: it needs the Bedrock system context (a superadmin path), never an ordinary tenant request.</summary>
public sealed class LensAccessDeniedException() : LensException("Lens is ops-only: this call needs the Bedrock system context (ITenantContextAccessor.UseSystem()) from a superadmin path.");
public sealed class InvalidAlertRuleException(IReadOnlyList<string> errors) : LensException("Invalid alert rule: " + string.Join("; ", errors)) { public IReadOnlyList<string> Errors { get; } = errors; }
