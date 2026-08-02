namespace Lens;

/// <summary>Telemetry ingestion. Never requires the system context — every service emits telemetry. Lossy by design under overload (see <see cref="LensIngestStats"/>).</summary>
public interface ILensIngest
{
    /// <summary>Queues without blocking; false when the buffer was full and the entry dropped.</summary>
    bool TryLog(LogEntry entry);
    bool TryRecordSpan(SpanRecord span);
    bool TryRecordMetric(MetricPoint point);

    /// <summary>Waits for buffer space instead of dropping.</summary>
    ValueTask LogAsync(LogEntry entry, CancellationToken cancellationToken = default);
    ValueTask RecordSpanAsync(SpanRecord span, CancellationToken cancellationToken = default);
    ValueTask RecordMetricAsync(MetricPoint point, CancellationToken cancellationToken = default);

    /// <summary>Completes when everything ingested so far is searchable.</summary>
    Task FlushAsync(CancellationToken cancellationToken = default);

    LensIngestStats Stats { get; }
}

public sealed record LensIngestStats(long Accepted, long Dropped);

/// <summary>Reads. Every call requires the Bedrock system context.</summary>
/// <exception cref="LensAccessDeniedException"/>
public interface ILensQuery
{
    Task<LogPage> SearchLogsAsync(LogQuery query, CancellationToken cancellationToken = default);
    Task<TraceView?> GetTraceAsync(string traceId, CancellationToken cancellationToken = default);
    Task<MetricSeries> QueryMetricAsync(MetricQuery query, CancellationToken cancellationToken = default);
}

/// <summary>Alert rules, alert state and retention. Every call requires the Bedrock system context.</summary>
/// <exception cref="LensAccessDeniedException"/>
public interface ILensAdmin
{
    Task UpsertRuleAsync(AlertRule rule, CancellationToken cancellationToken = default);
    Task<bool> DeleteRuleAsync(string name, CancellationToken cancellationToken = default);
    Task<IReadOnlyList<AlertRule>> ListRulesAsync(CancellationToken cancellationToken = default);
    Task<IReadOnlyList<AlertState>> GetAlertStatesAsync(CancellationToken cancellationToken = default);

    /// <summary>Evaluates every enabled rule now (the scheduled job does this every minute).</summary>
    Task EvaluateAlertsAsync(CancellationToken cancellationToken = default);

    /// <summary>Applies the retention policy now (the scheduled job does this daily). Returns documents removed per stream.</summary>
    Task<IReadOnlyDictionary<string, long>> RunRetentionAsync(CancellationToken cancellationToken = default);
}

/// <summary>Decides who may use Lens. The default allows only the Bedrock system context. Replace to add checks (e.g. a Passport platform permission) on top.</summary>
public interface ILensAccessPolicy
{
    bool IsAllowed();
}

/// <summary>Delivers alert transitions (fired / re-notify / resolved). Register any number: Signal email, a webhook, PagerDuty…</summary>
public interface ILensAlertNotifier
{
    Task NotifyAsync(AlertNotification notification, CancellationToken cancellationToken);
}

/// <summary>Optional hook before retention deletes data: copy it to cold storage. If it throws, that stream is not deleted this run.</summary>
public interface ILensArchiveSink
{
    /// <summary>Called with batches of documents (as stored) that are about to be deleted because they're older than <paramref name="cutoff"/>.</summary>
    Task ArchiveAsync(string stream, DateTimeOffset cutoff, IReadOnlyList<System.Text.Json.Nodes.JsonObject> documents, CancellationToken cancellationToken);
}

public interface ILensRuleStore
{
    Task UpsertAsync(AlertRule rule, CancellationToken ct);
    Task<bool> DeleteAsync(string name, CancellationToken ct);
    Task<IReadOnlyList<AlertRule>> ListAsync(CancellationToken ct);
    Task<AlertState?> GetStateAsync(string rule, CancellationToken ct);
    Task SaveStateAsync(AlertState state, CancellationToken ct);
    Task<IReadOnlyList<AlertState>> ListStatesAsync(CancellationToken ct);
    Task DeleteStateAsync(string rule, CancellationToken ct);
}
