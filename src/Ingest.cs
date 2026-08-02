using System.Text.Json.Nodes;
using Microsoft.Extensions.Options;
using Cistern;

namespace Lens;

internal static class LensCollections
{
    public static readonly CollectionDefinition Logs = new(LensStreams.Logs,
    [
        new FieldDefinition("message", FieldType.Text) { Weight = TextWeight.A },
        new FieldDefinition("exception", FieldType.Text) { Weight = TextWeight.C },
        new FieldDefinition("level", FieldType.Keyword), new FieldDefinition("service", FieldType.Keyword), new FieldDefinition("tenant", FieldType.Keyword),
        new FieldDefinition("traceId", FieldType.Keyword), new FieldDefinition("timestamp", FieldType.Date),
    ]);

    public static readonly CollectionDefinition Spans = new(LensStreams.Spans,
    [
        new FieldDefinition("name", FieldType.Text) { Weight = TextWeight.A },
        new FieldDefinition("service", FieldType.Keyword), new FieldDefinition("tenant", FieldType.Keyword), new FieldDefinition("traceId", FieldType.Keyword),
        new FieldDefinition("timestamp", FieldType.Date), new FieldDefinition("durationMs", FieldType.Number), new FieldDefinition("status", FieldType.Keyword),
    ]);

    public static readonly CollectionDefinition Metrics = new(LensStreams.Metrics,
    [
        new FieldDefinition("name", FieldType.Keyword), new FieldDefinition("service", FieldType.Keyword), new FieldDefinition("tenant", FieldType.Keyword),
        new FieldDefinition("timestamp", FieldType.Date), new FieldDefinition("value", FieldType.Number), new FieldDefinition("kind", FieldType.Keyword),
    ]);

    public static readonly CollectionDefinition[] All = [Logs, Spans, Metrics];
}

internal static class Documents
{
    public static readonly string[] Levels = ["Trace", "Debug", "Information", "Warning", "Error", "Critical"];
    public static string Iso(DateTimeOffset t) => t.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", System.Globalization.CultureInfo.InvariantCulture);

    public static string NormalizeLevel(string level)
        => Levels.FirstOrDefault(l => string.Equals(l, level, StringComparison.OrdinalIgnoreCase)) ?? (level.Equals("info", StringComparison.OrdinalIgnoreCase) ? "Information" : level.Equals("warn", StringComparison.OrdinalIgnoreCase) ? "Warning" : "Information");

    private static void Put(JsonObject o, string key, string? v) { if (!string.IsNullOrEmpty(v)) o[key] = v; }

    private static JsonObject? Attrs(IReadOnlyDictionary<string, string>? a) => a is { Count: > 0 } ? new JsonObject(a.Select(kv => KeyValuePair.Create(kv.Key, (JsonNode?)kv.Value))) : null;

    public static IndexDocument Log(LogEntry e)
    {
        var o = new JsonObject { ["message"] = Trim(e.Message, 32_000), ["level"] = NormalizeLevel(e.Level), ["service"] = e.Service, ["timestamp"] = Iso(e.Timestamp) };
        Put(o, "tenant", e.Tenant); Put(o, "traceId", e.TraceId); Put(o, "spanId", e.SpanId); Put(o, "exception", e.Exception is null ? null : Trim(e.Exception, 32_000));
        if (Attrs(e.Attributes) is { } a) o["attributes"] = a;
        return new IndexDocument(Guid.NewGuid().ToString("N"), o);
    }

    public static IndexDocument Span(SpanRecord s)
    {
        var o = new JsonObject
        {
            ["name"] = s.Name, ["service"] = s.Service, ["traceId"] = s.TraceId, ["spanId"] = s.SpanId, ["timestamp"] = Iso(s.Start),
            ["durationMs"] = s.Duration.TotalMilliseconds, ["status"] = s.Error ? "error" : "ok",
        };
        Put(o, "parentSpanId", s.ParentSpanId); Put(o, "tenant", s.Tenant);
        if (Attrs(s.Attributes) is { } a) o["attributes"] = a;
        return new IndexDocument($"{s.TraceId}:{s.SpanId}", o);
    }

    public static IndexDocument Metric(MetricPoint m)
    {
        var o = new JsonObject { ["name"] = m.Name, ["value"] = m.Value, ["service"] = m.Service, ["timestamp"] = Iso(m.Timestamp), ["kind"] = m.Kind.ToString().ToLowerInvariant() };
        Put(o, "tenant", m.Tenant);
        if (Attrs(m.Tags) is { } a) o["tags"] = a;
        return new IndexDocument(Guid.NewGuid().ToString("N"), o);
    }

    private static string Trim(string s, int max) => s.Length <= max ? s : s[..max];

    public static LogEntry ToLog(JsonObject o) => new(DateTimeOffset.Parse((string)o["timestamp"]!, null, System.Globalization.DateTimeStyles.AssumeUniversal), (string)o["level"]!, (string)o["message"]!, (string)o["service"]!)
    {
        Tenant = (string?)o["tenant"], TraceId = (string?)o["traceId"], SpanId = (string?)o["spanId"], Exception = (string?)o["exception"],
        Attributes = (o["attributes"] as JsonObject)?.ToDictionary(kv => kv.Key, kv => kv.Value?.ToString() ?? ""),
    };

    public static SpanRecord ToSpan(JsonObject o) => new((string)o["traceId"]!, (string)o["spanId"]!, (string?)o["parentSpanId"], (string)o["name"]!, (string)o["service"]!,
        DateTimeOffset.Parse((string)o["timestamp"]!, null, System.Globalization.DateTimeStyles.AssumeUniversal), TimeSpan.FromMilliseconds((double)o["durationMs"]!), (string?)o["status"] == "error")
    {
        Tenant = (string?)o["tenant"], Attributes = (o["attributes"] as JsonObject)?.ToDictionary(kv => kv.Key, kv => kv.Value?.ToString() ?? ""),
    };
}

internal sealed class LensIngest(IIndexWriter writer, IOptions<LensOptions> options) : ILensIngest
{
    private readonly string _tenant = options.Value.PlatformTenantId;
    private long _accepted, _dropped;

    public LensIngestStats Stats => new(Interlocked.Read(ref _accepted), Interlocked.Read(ref _dropped));

    private bool Try(string stream, IndexDocument d)
    {
        var ok = writer.TryIndexDocument(_tenant, stream, d);
        Interlocked.Increment(ref ok ? ref _accepted : ref _dropped);
        return ok;
    }

    private async ValueTask Add(string stream, IndexDocument d, CancellationToken ct)
    {
        await writer.IndexDocumentAsync(_tenant, stream, d, ct);
        Interlocked.Increment(ref _accepted);
    }

    public bool TryLog(LogEntry e) => Try(LensStreams.Logs, Documents.Log(e));
    public bool TryRecordSpan(SpanRecord s) => Try(LensStreams.Spans, Documents.Span(s));
    public bool TryRecordMetric(MetricPoint m) => Try(LensStreams.Metrics, Documents.Metric(m));
    public ValueTask LogAsync(LogEntry e, CancellationToken ct = default) => Add(LensStreams.Logs, Documents.Log(e), ct);
    public ValueTask RecordSpanAsync(SpanRecord s, CancellationToken ct = default) => Add(LensStreams.Spans, Documents.Span(s), ct);
    public ValueTask RecordMetricAsync(MetricPoint m, CancellationToken ct = default) => Add(LensStreams.Metrics, Documents.Metric(m), ct);
    public Task FlushAsync(CancellationToken ct = default) => writer.FlushAsync(ct);
}
