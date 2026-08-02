using System.Text.Json.Nodes;
using Microsoft.Extensions.Options;
using Bedrock;
using Cistern;
using Strata;

namespace Lens;

internal sealed class SystemContextAccessPolicy(ITenantContext tenant) : ILensAccessPolicy
{
    public bool IsAllowed() => tenant.IsSystem;
}

internal sealed class LensGuard(ILensAccessPolicy policy)
{
    public void Demand() { if (!policy.IsAllowed()) throw new LensAccessDeniedException(); }
}

internal sealed class LensQueryService(LensGuard guard, IStrata strata, ISearchBackend backend, IOptions<LensOptions> options) : ILensQuery
{
    private readonly LensOptions _o = options.Value;

    public static List<SearchFilter> LogFilters(string? minLevel, string? service, string? tenant, string? traceId, DateTimeOffset? from, DateTimeOffset? to)
    {
        var f = new List<SearchFilter>();
        if (minLevel is not null)
        {
            var i = Array.FindIndex(Documents.Levels, l => string.Equals(l, minLevel, StringComparison.OrdinalIgnoreCase));
            if (i < 0) throw new LensException($"Unknown level '{minLevel}'. Use one of: {string.Join(", ", Documents.Levels)}.");
            f.Add(SearchFilter.In("level", Documents.Levels.Skip(i).Select(l => (JsonNode?)l).ToArray()));
        }
        if (service is not null) f.Add(SearchFilter.Eq("service", service));
        if (tenant is not null) f.Add(SearchFilter.Eq("tenant", tenant));
        if (traceId is not null) f.Add(SearchFilter.Eq("traceId", traceId));
        if (from is not null) f.Add(SearchFilter.Gte("timestamp", Documents.Iso(from.Value)));
        if (to is not null) f.Add(SearchFilter.Lt("timestamp", Documents.Iso(to.Value)));
        return f;
    }

    public async Task<LogPage> SearchLogsAsync(LogQuery q, CancellationToken ct = default)
    {
        guard.Demand();
        var page = await strata.SearchAsync(_o.PlatformTenantId, LensStreams.Logs, q.Text, LogFilters(q.MinLevel, q.Service, q.Tenant, q.TraceId, q.From, q.To),
            new Pagination(q.Page, q.PageSize), [new SortSpec("timestamp", true)], ct);
        return new LogPage(page.Total, [.. page.Hits.Select(h => Documents.ToLog(h.Source))], page.Page, page.PageSize);
    }

    public async Task<TraceView?> GetTraceAsync(string traceId, CancellationToken ct = default)
    {
        guard.Demand();
        var spans = new List<SpanRecord>();
        for (var offset = 0; spans.Count < _o.MaxTraceSpans; offset += 1000)
        {
            var r = await backend.SearchAsync(new SearchRequest(_o.PlatformTenantId, LensStreams.Spans)
            {
                Filters = [SearchFilter.Eq("traceId", traceId)], Sort = [new SortSpec("timestamp")], Offset = offset, Limit = 1000,
            }, LensCollections.Spans, ct);
            spans.AddRange(r.Hits.Select(h => Documents.ToSpan(h.Source)));
            if (r.Hits.Count < 1000) break;
        }
        if (spans.Count == 0) return null;
        var start = spans.Min(s => s.Start); var end = spans.Max(s => s.Start + s.Duration);
        return new TraceView(traceId, spans, end - start, spans.Any(s => s.Error));
    }

    public async Task<MetricSeries> QueryMetricAsync(MetricQuery q, CancellationToken ct = default)
    {
        guard.Demand();
        if (q.Bucket <= TimeSpan.Zero) throw new LensException("Bucket must be positive.");
        if (q.To <= q.From) throw new LensException("To must be after From.");
        if ((q.To - q.From).Ticks / q.Bucket.Ticks > 10_000) throw new LensException("That range and bucket size would produce more than 10000 buckets.");

        var (points, truncated) = await ReadPointsAsync(q.Name, q.Service, q.Tenant, q.From, q.To, ct);
        var buckets = points.GroupBy(p => (p.Ts - q.From).Ticks / q.Bucket.Ticks).OrderBy(g => g.Key)
            .Select(g => new MetricBucket(q.From + TimeSpan.FromTicks(g.Key * q.Bucket.Ticks), Aggregate(g.Select(p => p.Value).ToList(), q.Aggregation), g.Count())).ToList();
        return new MetricSeries(q.Name, buckets, truncated);
    }

    internal async Task<(List<(DateTimeOffset Ts, double Value)> Points, bool Truncated)> ReadPointsAsync(string name, string? service, string? tenant, DateTimeOffset from, DateTimeOffset to, CancellationToken ct)
    {
        var filters = new List<SearchFilter> { SearchFilter.Eq("name", name), SearchFilter.Gte("timestamp", Documents.Iso(from)), SearchFilter.Lt("timestamp", Documents.Iso(to)) };
        if (service is not null) filters.Add(SearchFilter.Eq("service", service));
        if (tenant is not null) filters.Add(SearchFilter.Eq("tenant", tenant));

        var points = new List<(DateTimeOffset, double)>(); var truncated = false;
        for (var offset = 0; ; offset += 1000)
        {
            if (points.Count >= _o.MaxMetricPoints) { truncated = true; break; }
            var r = await backend.SearchAsync(new SearchRequest(_o.PlatformTenantId, LensStreams.Metrics) { Filters = filters, Sort = [new SortSpec("timestamp", true)], Offset = offset, Limit = 1000 }, LensCollections.Metrics, ct);
            points.AddRange(r.Hits.Select(h => (DateTimeOffset.Parse((string)h.Source["timestamp"]!, null, System.Globalization.DateTimeStyles.AssumeUniversal), (double)h.Source["value"]!)));
            if (r.Hits.Count < 1000) break;
        }
        return (points, truncated);
    }

    public static double Aggregate(IReadOnlyList<double> v, Aggregation a) => a switch
    {
        Aggregation.Sum => v.Sum(),
        Aggregation.Min => v.Min(),
        Aggregation.Max => v.Max(),
        Aggregation.Count => v.Count,
        _ => v.Average(),
    };
}
