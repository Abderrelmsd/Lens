using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Cistern;

namespace Lens;

internal sealed class LensAdminService(LensGuard guard, ILensRuleStore rules, AlertEvaluator alerts, IIndexWriter writer, ISearchBackend backend, IServiceProvider sp,
    IOptions<LensOptions> options, TimeProvider time, ILogger<LensAdminService> logger) : ILensAdmin
{
    private readonly LensOptions _o = options.Value;

    public async Task UpsertRuleAsync(AlertRule rule, CancellationToken ct = default)
    {
        guard.Demand();
        var errors = AlertEvaluator.Validate(rule);
        if (errors.Count > 0) throw new InvalidAlertRuleException(errors);
        await rules.UpsertAsync(rule, ct);
    }

    public async Task<bool> DeleteRuleAsync(string name, CancellationToken ct = default)
    {
        guard.Demand();
        await rules.DeleteStateAsync(name, ct);
        return await rules.DeleteAsync(name, ct);
    }

    public Task<IReadOnlyList<AlertRule>> ListRulesAsync(CancellationToken ct = default) { guard.Demand(); return rules.ListAsync(ct); }
    public Task<IReadOnlyList<AlertState>> GetAlertStatesAsync(CancellationToken ct = default) { guard.Demand(); return rules.ListStatesAsync(ct); }
    public Task EvaluateAlertsAsync(CancellationToken ct = default) { guard.Demand(); return alerts.EvaluateAllAsync(ct); }

    public async Task<IReadOnlyDictionary<string, long>> RunRetentionAsync(CancellationToken ct = default)
    {
        guard.Demand();
        var now = time.GetUtcNow();
        var streams = new (string Stream, CollectionDefinition Def, TimeSpan Keep)[]
        {
            (LensStreams.Logs, LensCollections.Logs, _o.LogRetention), (LensStreams.Spans, LensCollections.Spans, _o.SpanRetention), (LensStreams.Metrics, LensCollections.Metrics, _o.MetricRetention),
        };
        var removed = new Dictionary<string, long>();
        var sink = sp.GetService<ILensArchiveSink>();

        foreach (var (stream, def, keep) in streams)
        {
            var cutoff = now - keep;
            var filter = new[] { SearchFilter.Lt("timestamp", Documents.Iso(cutoff)) };
            try
            {
                if (sink is not null) await ArchiveAsync(sink, stream, def, cutoff, filter, ct);
                removed[stream] = await writer.DeleteWhereAsync(_o.PlatformTenantId, stream, filter, ct);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logger.LogError(ex, "Retention for {Stream} failed; nothing was deleted this run", stream);
                removed[stream] = 0;
            }
        }
        return removed;
    }

    private async Task ArchiveAsync(ILensArchiveSink sink, string stream, CollectionDefinition def, DateTimeOffset cutoff, SearchFilter[] filter, CancellationToken ct)
    {
        for (var offset = 0; offset < SearchValidation.MaxOffset; offset += 1000)
        {
            var page = await backend.SearchAsync(new SearchRequest(_o.PlatformTenantId, stream) { Filters = filter, Sort = [new SortSpec("timestamp")], Offset = offset, Limit = 1000 }, def, ct);
            if (page.Hits.Count == 0) return;
            await sink.ArchiveAsync(stream, cutoff, [.. page.Hits.Select(h => h.Source)], ct);
            if (page.Hits.Count < 1000) return;
        }
    }
}
