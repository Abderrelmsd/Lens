using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Cistern;
using Mesh;
using Strata;

namespace Lens;

internal sealed class InMemoryLensRuleStore : ILensRuleStore
{
    private readonly ConcurrentDictionary<string, AlertRule> _rules = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, AlertState> _states = new(StringComparer.Ordinal);

    public Task UpsertAsync(AlertRule rule, CancellationToken ct) { _rules[rule.Name] = rule; return Task.CompletedTask; }
    public Task<bool> DeleteAsync(string name, CancellationToken ct) => Task.FromResult(_rules.TryRemove(name, out _));
    public Task<IReadOnlyList<AlertRule>> ListAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<AlertRule>>([.. _rules.Values.OrderBy(r => r.Name, StringComparer.Ordinal)]);
    public Task<AlertState?> GetStateAsync(string rule, CancellationToken ct) => Task.FromResult(_states.GetValueOrDefault(rule));
    public Task SaveStateAsync(AlertState s, CancellationToken ct) { _states[s.Rule] = s; return Task.CompletedTask; }
    public Task<IReadOnlyList<AlertState>> ListStatesAsync(CancellationToken ct) => Task.FromResult<IReadOnlyList<AlertState>>([.. _states.Values.OrderBy(s => s.Rule, StringComparer.Ordinal)]);
    public Task DeleteStateAsync(string rule, CancellationToken ct) { _states.TryRemove(rule, out _); return Task.CompletedTask; }
}

internal sealed class AlertEvaluator(ILensRuleStore store, IStrata strata, LensQueryService query, IEnumerable<ILensAlertNotifier> notifiers, IServiceProvider sp,
    IOptions<LensOptions> options, TimeProvider time, ILogger<AlertEvaluator> logger)
{
    private readonly LensOptions _o = options.Value;

    public static IReadOnlyList<string> Validate(AlertRule r)
    {
        var e = new List<string>();
        if (string.IsNullOrWhiteSpace(r.Name) || r.Name.Length > 100) e.Add("Name is required (max 100 characters).");
        if (r.Kind == AlertKind.Metric && string.IsNullOrWhiteSpace(r.Metric)) e.Add("Metric rules need a Metric name.");
        if (r.Window <= TimeSpan.Zero || r.Window > TimeSpan.FromDays(7)) e.Add("Window must be between 0 and 7 days.");
        if (r.ConsecutiveBreaches is < 1 or > 100) e.Add("ConsecutiveBreaches must be 1-100.");
        if (r.MinLevel is not null && !Documents.Levels.Contains(r.MinLevel, StringComparer.OrdinalIgnoreCase)) e.Add($"MinLevel '{r.MinLevel}' is not a level.");
        if (r.Kind == AlertKind.LogCount && r.Aggregation != Aggregation.Count && r.Aggregation != Aggregation.Avg) { /* aggregation is ignored for log counts */ }
        return e;
    }

    public async Task EvaluateAllAsync(CancellationToken ct)
    {
        foreach (var rule in await store.ListAsync(ct))
        {
            if (!rule.Enabled) { await store.DeleteStateAsync(rule.Name, ct); continue; }
            try { await EvaluateAsync(rule, ct); }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogError(ex, "Evaluating alert rule {Rule} failed", rule.Name); }
        }
    }

    private async Task EvaluateAsync(AlertRule rule, CancellationToken ct)
    {
        var now = time.GetUtcNow();
        var value = await ComputeAsync(rule, now, ct);
        var breaching = value is null ? rule.NoDataIsBreach : Compare(value.Value, rule.Comparison, rule.Threshold);

        var state = await store.GetStateAsync(rule.Name, ct) ?? new AlertState(rule.Name, AlertStatus.Ok, now, null, 0, now, null);
        var breaches = breaching ? state.Breaches + 1 : 0;

        if (state.Status == AlertStatus.Ok && breaching && breaches >= rule.ConsecutiveBreaches)
        {
            await SaveAndNotify(rule, new AlertState(rule.Name, AlertStatus.Firing, now, value, breaches, now, now), value, now, renotify: false, ct);
        }
        else if (state.Status == AlertStatus.Firing && !breaching)
        {
            await store.SaveStateAsync(new AlertState(rule.Name, AlertStatus.Ok, now, value, 0, now, state.LastNotified), ct);
            await Deliver(new AlertNotification(rule, AlertStatus.Ok, value, now, false), ct);
            await Publish(new AlertResolved(rule.Name, rule.Severity, value, now));
        }
        else if (state.Status == AlertStatus.Firing && rule.RenotifyAfter is { } after && now - (state.LastNotified ?? state.Since) >= after)
        {
            await SaveAndNotify(rule, state with { LastValue = value, Breaches = breaches, LastEvaluated = now, LastNotified = now }, value, now, renotify: true, ct);
        }
        else await store.SaveStateAsync(state with { LastValue = value, Breaches = breaches, LastEvaluated = now }, ct);
    }

    private async Task SaveAndNotify(AlertRule rule, AlertState state, double? value, DateTimeOffset now, bool renotify, CancellationToken ct)
    {
        await store.SaveStateAsync(state, ct);
        await Deliver(new AlertNotification(rule, AlertStatus.Firing, value, now, renotify), ct);
        if (!renotify) await Publish(new AlertFired(rule.Name, rule.Severity, value, rule.Threshold, now));
    }

    private async Task Deliver(AlertNotification n, CancellationToken ct)
    {
        foreach (var notifier in notifiers)
        {
            try { await notifier.NotifyAsync(n, ct); }
            catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogError(ex, "Alert notifier {Notifier} failed for rule {Rule}", notifier.GetType().Name, n.Rule.Name); }
        }
    }

    private async Task Publish<T>(T evt) where T : notnull
    {
        if (sp.GetService<IEventBus>() is not { } bus) return;
        try { await bus.PublishAsync(evt); } catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogWarning(ex, "Publishing {Event} failed", typeof(T).Name); }
    }

    private async Task<double?> ComputeAsync(AlertRule r, DateTimeOffset now, CancellationToken ct)
    {
        var from = now - r.Window;
        if (r.Kind == AlertKind.LogCount)
        {
            var page = await strata.SearchAsync(_o.PlatformTenantId, LensStreams.Logs, r.Text, LensQueryService.LogFilters(r.MinLevel, r.Service, r.Tenant, null, from, now.AddTicks(1)), new Pagination(1, 1), cancellationToken: ct);
            return page.Total;
        }
        var (points, _) = await query.ReadPointsAsync(r.Metric!, r.Service, r.Tenant, from, now.AddTicks(1), ct);
        return points.Count == 0 ? null : LensQueryService.Aggregate([.. points.Select(p => p.Value)], r.Aggregation);
    }

    private static bool Compare(double v, Comparison c, double t) => c switch { Comparison.Gt => v > t, Comparison.Gte => v >= t, Comparison.Lt => v < t, _ => v <= t };
}
