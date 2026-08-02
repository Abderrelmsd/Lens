using System.Diagnostics;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Bedrock;
using Cistern;
using Mesh;
using Metronome;
using Strata;

namespace Lens.Tests;

public sealed class FakeTime(DateTimeOffset now) : TimeProvider
{
    public DateTimeOffset Now { get; set; } = now;
    public override DateTimeOffset GetUtcNow() => Now;
    public void Advance(TimeSpan by) => Now += by;
}

public sealed class RecordingNotifier : ILensAlertNotifier
{
    public List<AlertNotification> Sent { get; } = [];
    public Task NotifyAsync(AlertNotification n, CancellationToken ct) { lock (Sent) Sent.Add(n); return Task.CompletedTask; }
}

public sealed class RecordingArchive : ILensArchiveSink
{
    public Dictionary<string, List<JsonObject>> Archived { get; } = [];
    public bool Fail;
    public Task ArchiveAsync(string stream, DateTimeOffset cutoff, IReadOnlyList<JsonObject> docs, CancellationToken ct)
    {
        if (Fail) throw new IOException("cold storage offline");
        lock (Archived) { if (!Archived.TryGetValue(stream, out var l)) Archived[stream] = l = []; l.AddRange(docs.Select(d => (JsonObject)d.DeepClone())); }
        return Task.CompletedTask;
    }
}

public sealed class Env : IAsyncDisposable
{
    public static readonly DateTimeOffset T0 = new(2026, 3, 15, 12, 0, 0, TimeSpan.Zero);
    public FakeTime Time { get; } = new(T0);
    public ServiceProvider Sp { get; }
    public RecordingNotifier Notifier { get; } = new();
    public RecordingArchive Archive { get; } = new();
    public List<string> Events { get; } = [];
    public ITenantContextAccessor Tenants => Sp.GetRequiredService<ITenantContextAccessor>();
    public ILensIngest Ingest => Sp.GetRequiredService<ILensIngest>();
    public ILensQuery Query => Sp.GetRequiredService<ILensQuery>();
    public ILensAdmin Admin => Sp.GetRequiredService<ILensAdmin>();
    public ISearchBackend Backend => Sp.GetRequiredService<ISearchBackend>();
    private readonly List<IHostedService> _hosts = [];

    public Env(Action<IServiceCollection>? more = null, Action<LensOptions>? configure = null, bool archive = false)
    {
        var s = new ServiceCollection();
        s.AddLogging(b => b.SetMinimumLevel(LogLevel.None));
        s.AddSingleton<TimeProvider>(Time);
        var ambient = new AmbientTenantContext();
        s.AddSingleton(ambient); s.AddSingleton<ITenantContextAccessor>(ambient); s.AddSingleton<ITenantContext>(ambient);
        s.AddMesh();
        s.AddCistern(o => { o.FlushInterval = TimeSpan.FromMilliseconds(20); });
        s.AddStrata();
        s.AddMetronome();
        s.AddLens(configure);
        s.AddSingleton<ILensAlertNotifier>(Notifier);
        if (archive) s.AddSingleton<ILensArchiveSink>(Archive);
        more?.Invoke(s);
        Sp = s.BuildServiceProvider();
        Sp.GetRequiredService<IEventBus>().SubscribeRaw(null, (e, _) => { lock (Events) Events.Add(e.EventName); return Task.CompletedTask; });
    }

    public async Task StartAsync()
    {
        foreach (var h in Sp.GetServices<IHostedService>())
            if (h.GetType().Name is "IndexWriter" or "RuleSeeder" or "LensTracingHost") { _hosts.Add(h); await h.StartAsync(default); }
    }

    public async Task Flush() => await Ingest.FlushAsync();

    public async ValueTask DisposeAsync()
    {
        foreach (var h in _hosts) await h.StopAsync(new CancellationTokenSource(2000).Token);
        await Sp.DisposeAsync();
    }

    public DateTimeOffset Ago(TimeSpan by) => Time.Now - by;
    public LogEntry Log(string level, string msg, string service = "api", TimeSpan? ago = null, string? tenant = null, string? trace = null) => new(Ago(ago ?? TimeSpan.Zero), level, msg, service) { Tenant = tenant, TraceId = trace };
    public MetricPoint Metric(string name, double v, TimeSpan? ago = null, string service = "api", string? tenant = null) => new(name, v, Ago(ago ?? TimeSpan.Zero), service) { Tenant = tenant };
}

public class AccessTests
{
    [Fact]
    public async Task Queries_and_admin_need_the_system_context_but_ingest_does_not()
    {
        await using var env = new Env();
        await env.StartAsync();
        Assert.True(env.Ingest.TryLog(env.Log("Error", "boom")));                          // any service can emit telemetry, tenant or not
        using (env.Tenants.Use("acme")) Assert.True(env.Ingest.TryLog(env.Log("Error", "from a tenant request")));
        await env.Flush();

        async Task Denied(Func<Task> call) => await Assert.ThrowsAsync<LensAccessDeniedException>(call);
        foreach (var scope in new Func<IDisposable?>[] { () => null, () => env.Tenants.Use("acme") })
        {
            using var _ = scope();
            await Denied(() => env.Query.SearchLogsAsync(new LogQuery()));
            await Denied(() => env.Query.GetTraceAsync("t"));
            await Denied(() => env.Query.QueryMetricAsync(new MetricQuery("m", env.Ago(TimeSpan.FromHours(1)), env.Time.Now, TimeSpan.FromMinutes(5))));
            await Denied(() => env.Admin.ListRulesAsync());
            await Denied(() => env.Admin.UpsertRuleAsync(new AlertRule("r", AlertKind.LogCount)));
            await Denied(() => env.Admin.RunRetentionAsync());
            await Denied(() => env.Admin.EvaluateAlertsAsync());
            await Denied(() => env.Admin.GetAlertStatesAsync());
        }
        using (env.Tenants.UseSystem()) Assert.Equal(2, (await env.Query.SearchLogsAsync(new LogQuery())).Total);
    }

    [Fact]
    public async Task The_access_policy_can_be_tightened()
    {
        await using var env = new Env(s => s.AddLensAccessPolicy<DenyAll>());
        using var _ = env.Tenants.UseSystem();
        await Assert.ThrowsAsync<LensAccessDeniedException>(() => env.Query.SearchLogsAsync(new LogQuery()));
    }

    private sealed class DenyAll : ILensAccessPolicy { public bool IsAllowed() => false; }

    [Fact]
    public async Task Telemetry_lives_in_the_platform_partition_not_in_any_tenants()
    {
        await using var env = new Env();
        await env.StartAsync();
        using (env.Tenants.Use("acme")) env.Ingest.TryLog(env.Log("Error", "secret ops data", tenant: "acme"));
        await env.Flush();
        Assert.Equal(1, await env.Backend.CountAsync("_platform", LensStreams.Logs));
        Assert.Equal(0, await env.Backend.CountAsync("acme", LensStreams.Logs));            // a tenant-scoped search (Compass) can never see it
    }
}

public class QueryTests
{
    [Fact]
    public async Task Logs_are_searchable_by_text_level_service_tenant_and_time_newest_first()
    {
        await using var env = new Env();
        await env.StartAsync();
        var i = env.Ingest;
        i.TryLog(env.Log("Information", "Order created", "orders", TimeSpan.FromMinutes(50), "acme"));
        i.TryLog(env.Log("Warning", "Payment retry needed", "billing", TimeSpan.FromMinutes(40), "acme"));
        i.TryLog(env.Log("Error", "Payment failed for order", "billing", TimeSpan.FromMinutes(30), "globex"));
        i.TryLog(env.Log("Critical", "Database unreachable", "orders", TimeSpan.FromMinutes(20)));
        i.TryLog(env.Log("Debug", "cache warmed", "orders", TimeSpan.FromMinutes(10)));
        await env.Flush();
        using var _ = env.Tenants.UseSystem();

        async Task<string[]> Q(LogQuery q) => [.. (await env.Query.SearchLogsAsync(q)).Entries.Select(e => e.Message)];
        Assert.Equal(["cache warmed", "Database unreachable", "Payment failed for order", "Payment retry needed", "Order created"], await Q(new LogQuery()));   // newest first
        Assert.Equal(["Database unreachable", "Payment failed for order"], await Q(new LogQuery { MinLevel = "Error" }));
        Assert.Equal(["Payment failed for order", "Payment retry needed"], await Q(new LogQuery { Text = "payment" }));
        Assert.Equal(["Payment failed for order"], await Q(new LogQuery { Text = "payment order", Service = "billing" }));
        Assert.Equal(["Payment retry needed", "Order created"], await Q(new LogQuery { Tenant = "acme" }));
        Assert.Equal(["Database unreachable", "Payment failed for order"], await Q(new LogQuery { From = env.Ago(TimeSpan.FromMinutes(35)), To = env.Ago(TimeSpan.FromMinutes(15)) }));
        Assert.Equal(["Payment failed for order"], await Q(new LogQuery { Text = "\"payment failed\" OR nothing", MinLevel = "Warning" }));

        var page2 = await env.Query.SearchLogsAsync(new LogQuery { Page = 2, PageSize = 2 });
        Assert.Equal((5, 2), (page2.Total, page2.Entries.Count));
        await Assert.ThrowsAsync<LensException>(() => env.Query.SearchLogsAsync(new LogQuery { MinLevel = "loud" }));
    }

    [Fact]
    public async Task A_trace_is_reassembled_from_its_spans_with_duration_and_error_flag()
    {
        await using var env = new Env();
        await env.StartAsync();
        var start = env.Ago(TimeSpan.FromMinutes(5));
        env.Ingest.TryRecordSpan(new SpanRecord("trace1", "s2", "s1", "db query", "orders", start.AddMilliseconds(20), TimeSpan.FromMilliseconds(60), Error: true));
        env.Ingest.TryRecordSpan(new SpanRecord("trace1", "s1", null, "GET /orders", "api", start, TimeSpan.FromMilliseconds(120)) { Tenant = "acme" });
        env.Ingest.TryRecordSpan(new SpanRecord("other", "x", null, "unrelated", "api", start, TimeSpan.FromMilliseconds(5)));
        await env.Flush();
        using var _ = env.Tenants.UseSystem();

        var trace = await env.Query.GetTraceAsync("trace1");
        Assert.Equal(["s1", "s2"], trace!.Spans.Select(s => s.SpanId));                       // by start time
        Assert.Equal(TimeSpan.FromMilliseconds(120), trace.Duration);
        Assert.True(trace.HasErrors);
        Assert.Equal("s1", trace.Spans[1].ParentSpanId);
        Assert.Equal("acme", trace.Spans[0].Tenant);
        Assert.Null(await env.Query.GetTraceAsync("missing"));
    }

    [Fact]
    public async Task Metrics_aggregate_into_time_buckets_with_filters()
    {
        await using var env = new Env();
        await env.StartAsync();
        var from = env.Ago(TimeSpan.FromMinutes(30));
        foreach (var (m, v) in new[] { (28, 10.0), (26, 20.0), (18, 30.0), (16, 50.0), (5, 100.0) }) env.Ingest.TryRecordMetric(env.Metric("latency", v, TimeSpan.FromMinutes(m)));
        env.Ingest.TryRecordMetric(env.Metric("latency", 999, TimeSpan.FromMinutes(27), service: "worker"));
        env.Ingest.TryRecordMetric(env.Metric("other", 1, TimeSpan.FromMinutes(27)));
        env.Ingest.TryRecordMetric(env.Metric("latency", 7, TimeSpan.FromMinutes(6), tenant: "acme"));
        await env.Flush();
        using var _ = env.Tenants.UseSystem();

        async Task<MetricSeries> S(Aggregation a, string? service = "api", string? tenant = null)
            => await env.Query.QueryMetricAsync(new MetricQuery("latency", from, env.Time.Now, TimeSpan.FromMinutes(10), a) { Service = service, Tenant = tenant });

        var avg = await S(Aggregation.Avg);
        Assert.Equal([(from, 15.0, 2), (from.AddMinutes(10), 40.0, 2), (from.AddMinutes(20), 53.5, 2)], avg.Buckets.Select(b => (b.Start, b.Value, b.Count)));
        Assert.Equal([30.0, 80.0, 107.0], (await S(Aggregation.Sum)).Buckets.Select(b => b.Value));
        Assert.Equal([20.0, 50.0, 100.0], (await S(Aggregation.Max)).Buckets.Select(b => b.Value));
        Assert.Equal([2.0, 2.0, 2.0], (await S(Aggregation.Count)).Buckets.Select(b => b.Value));
        Assert.Equal([999.0], (await S(Aggregation.Max, "worker")).Buckets.Select(b => b.Value));
        Assert.Equal([7.0], (await S(Aggregation.Avg, null, "acme")).Buckets.Select(b => b.Value));
        Assert.Empty((await env.Query.QueryMetricAsync(new MetricQuery("nope", from, env.Time.Now, TimeSpan.FromMinutes(10)))).Buckets);

        await Assert.ThrowsAsync<LensException>(() => env.Query.QueryMetricAsync(new MetricQuery("latency", from, env.Time.Now, TimeSpan.FromMilliseconds(1))));
        await Assert.ThrowsAsync<LensException>(() => env.Query.QueryMetricAsync(new MetricQuery("latency", env.Time.Now, from, TimeSpan.FromMinutes(1))));
    }

    [Fact]
    public async Task Very_large_metric_ranges_report_truncation()
    {
        await using var env = new Env(configure: o => o.MaxMetricPoints = 1000);
        await env.StartAsync();
        for (var n = 0; n < 1500; n++) env.Ingest.TryRecordMetric(env.Metric("hits", 1, TimeSpan.FromSeconds(n)));
        await env.Flush();
        using var _ = env.Tenants.UseSystem();
        var s = await env.Query.QueryMetricAsync(new MetricQuery("hits", env.Ago(TimeSpan.FromHours(1)), env.Time.Now, TimeSpan.FromHours(1), Aggregation.Count));
        Assert.True(s.Truncated);
        Assert.InRange(s.Buckets.Single().Value, 1000, 2000);
    }
}

public class AlertTests
{
    private static AlertRule HighLatency(Action<AlertRuleBuilder>? tweak = null)
    {
        var b = new AlertRuleBuilder(); tweak?.Invoke(b);
        return new AlertRule("high-latency", AlertKind.Metric) { Metric = "latency", Aggregation = Aggregation.Avg, Window = TimeSpan.FromMinutes(5), Comparison = Comparison.Gt, Threshold = 100, ConsecutiveBreaches = b.Consecutive, RenotifyAfter = b.Renotify, NoDataIsBreach = b.NoData, Service = "api" };
    }

    private sealed class AlertRuleBuilder { public int Consecutive = 1; public TimeSpan? Renotify; public bool NoData; }

    [Fact]
    public async Task A_breached_threshold_fires_once_notifies_and_resolves_when_it_recovers()
    {
        await using var env = new Env();
        await env.StartAsync();
        using var _ = env.Tenants.UseSystem();
        await env.Admin.UpsertRuleAsync(HighLatency());

        env.Ingest.TryRecordMetric(env.Metric("latency", 50, TimeSpan.FromMinutes(1))); await env.Flush();
        await env.Admin.EvaluateAlertsAsync();
        Assert.Equal(AlertStatus.Ok, (await env.Admin.GetAlertStatesAsync()).Single().Status);
        Assert.Empty(env.Notifier.Sent);

        env.Time.Advance(TimeSpan.FromMinutes(1));
        env.Ingest.TryRecordMetric(env.Metric("latency", 400, TimeSpan.FromSeconds(10))); await env.Flush();   // avg (50, 400) = 225 > 100
        await env.Admin.EvaluateAlertsAsync();
        await env.Admin.EvaluateAlertsAsync();                                                                  // still breaching: no second notification
        var fired = Assert.Single(env.Notifier.Sent);
        Assert.Equal((AlertStatus.Firing, 225.0, false), (fired.Status, fired.Value!.Value, fired.Renotification));
        Assert.Contains("lens.alert-fired", env.Events);
        Assert.Equal(AlertStatus.Firing, (await env.Admin.GetAlertStatesAsync()).Single().Status);

        env.Time.Advance(TimeSpan.FromMinutes(10));                                                             // the slow points age out of the window
        env.Ingest.TryRecordMetric(env.Metric("latency", 20, TimeSpan.FromSeconds(5))); await env.Flush();
        await env.Admin.EvaluateAlertsAsync();
        Assert.Equal([AlertStatus.Firing, AlertStatus.Ok], env.Notifier.Sent.Select(n => n.Status));
        Assert.Contains("lens.alert-resolved", env.Events);
        Assert.Equal(AlertStatus.Ok, (await env.Admin.GetAlertStatesAsync()).Single().Status);
    }

    [Fact]
    public async Task Consecutive_breaches_debounce_and_renotify_repeats_while_firing()
    {
        await using var env = new Env();
        await env.StartAsync();
        using var _ = env.Tenants.UseSystem();
        await env.Admin.UpsertRuleAsync(HighLatency(b => { b.Consecutive = 3; b.Renotify = TimeSpan.FromMinutes(30); }));
        env.Ingest.TryRecordMetric(env.Metric("latency", 500, TimeSpan.FromMinutes(1))); await env.Flush();

        await env.Admin.EvaluateAlertsAsync(); await env.Admin.EvaluateAlertsAsync();
        Assert.Empty(env.Notifier.Sent);                                                                        // 2 of 3
        await env.Admin.EvaluateAlertsAsync();
        Assert.Single(env.Notifier.Sent);

        env.Time.Advance(TimeSpan.FromMinutes(29)); env.Ingest.TryRecordMetric(env.Metric("latency", 500, TimeSpan.FromSeconds(1))); await env.Flush();
        await env.Admin.EvaluateAlertsAsync();
        Assert.Single(env.Notifier.Sent);
        env.Time.Advance(TimeSpan.FromMinutes(2)); env.Ingest.TryRecordMetric(env.Metric("latency", 500, TimeSpan.FromSeconds(1))); await env.Flush();
        await env.Admin.EvaluateAlertsAsync();
        Assert.Equal([false, true], env.Notifier.Sent.Select(n => n.Renotification));
        Assert.Single(env.Events, e => e == "lens.alert-fired");                                                // the event marks the incident, not each reminder
    }

    [Fact]
    public async Task A_dead_service_can_be_alerted_on_by_treating_no_data_as_a_breach()
    {
        await using var env = new Env();
        await env.StartAsync();
        using var _ = env.Tenants.UseSystem();
        await env.Admin.UpsertRuleAsync(HighLatency(b => b.NoData = true));
        await env.Admin.UpsertRuleAsync(HighLatency() with { Name = "quiet-ok" });
        await env.Admin.EvaluateAlertsAsync();
        Assert.Equal(["high-latency"], env.Notifier.Sent.Select(n => n.Rule.Name));
        Assert.Null(env.Notifier.Sent[0].Value);
    }

    [Fact]
    public async Task Log_count_rules_fire_on_error_bursts()
    {
        await using var env = new Env();
        await env.StartAsync();
        using var _ = env.Tenants.UseSystem();
        await env.Admin.UpsertRuleAsync(new AlertRule("error-burst", AlertKind.LogCount) { MinLevel = "Error", Service = "billing", Window = TimeSpan.FromMinutes(10), Comparison = Comparison.Gte, Threshold = 3, Severity = "critical" });

        for (var n = 0; n < 2; n++) env.Ingest.TryLog(env.Log("Error", "charge failed", "billing", TimeSpan.FromMinutes(1 + n)));
        env.Ingest.TryLog(env.Log("Error", "elsewhere", "orders", TimeSpan.FromMinutes(1)));
        env.Ingest.TryLog(env.Log("Warning", "not an error", "billing", TimeSpan.FromMinutes(1)));
        env.Ingest.TryLog(env.Log("Error", "too old", "billing", TimeSpan.FromMinutes(30)));
        await env.Flush(); await env.Admin.EvaluateAlertsAsync();
        Assert.Empty(env.Notifier.Sent);                                                                        // 2 < 3

        env.Ingest.TryLog(env.Log("Critical", "charge failed again", "billing", TimeSpan.FromSeconds(5))); await env.Flush();
        await env.Admin.EvaluateAlertsAsync();
        var n1 = Assert.Single(env.Notifier.Sent);
        Assert.Equal((3.0, "critical"), (n1.Value!.Value, n1.Rule.Severity));
    }

    [Fact]
    public async Task Rules_are_validated_disabled_ones_are_skipped_and_broken_notifiers_dont_stop_evaluation()
    {
        await using var env = new Env(s => s.AddSingleton<ILensAlertNotifier>(new ThrowingNotifier()));
        await env.StartAsync();
        using var _ = env.Tenants.UseSystem();

        var bad = await Assert.ThrowsAsync<InvalidAlertRuleException>(() => env.Admin.UpsertRuleAsync(new AlertRule("", AlertKind.Metric) { Window = TimeSpan.Zero, MinLevel = "loud", ConsecutiveBreaches = 0 }));
        Assert.True(bad.Errors.Count >= 4);

        await env.Admin.UpsertRuleAsync(HighLatency() with { Name = "off", Enabled = false, NoDataIsBreach = true });
        await env.Admin.UpsertRuleAsync(HighLatency() with { Name = "on", NoDataIsBreach = true });
        await env.Admin.EvaluateAlertsAsync();                                                                  // ThrowingNotifier throws; RecordingNotifier still runs
        Assert.Equal(["on"], env.Notifier.Sent.Select(n => n.Rule.Name));
        Assert.Equal(["on"], (await env.Admin.GetAlertStatesAsync()).Select(s => s.Rule));

        Assert.True(await env.Admin.DeleteRuleAsync("on"));
        Assert.Empty(await env.Admin.GetAlertStatesAsync());
        Assert.False(await env.Admin.DeleteRuleAsync("on"));
    }

    private sealed class ThrowingNotifier : ILensAlertNotifier { public Task NotifyAsync(AlertNotification n, CancellationToken ct) => throw new InvalidOperationException("pager down"); }

    [Fact]
    public async Task Rules_from_options_are_loaded_at_startup_and_invalid_ones_fail_validation()
    {
        await using var env = new Env(configure: o => o.Rules.Add(HighLatency()));
        await env.StartAsync();
        using var _ = env.Tenants.UseSystem();
        Assert.Equal(["high-latency"], (await env.Admin.ListRulesAsync()).Select(r => r.Name));

        var s = new ServiceCollection().AddLogging();
        s.AddLens(o => o.Rules.Add(new AlertRule("bad", AlertKind.Metric)));
        var ex = Assert.Throws<Microsoft.Extensions.Options.OptionsValidationException>(() => s.BuildServiceProvider().GetRequiredService<Microsoft.Extensions.Options.IOptions<LensOptions>>().Value);
        Assert.Contains(ex.Failures, f => f.Contains("Metric rules need a Metric name"));
    }

    [Fact]
    public async Task The_scheduled_jobs_evaluate_alerts_and_apply_retention_as_the_platform()
    {
        await using var env = new Env();
        await env.StartAsync();
        var metronome = env.Sp.GetRequiredService<IMetronome>();
        Assert.Contains("lens:alerts", (await metronome.ListJobsAsync()).Select(j => j.Name));
        Assert.Contains("lens:retention", (await metronome.ListJobsAsync()).Select(j => j.Name));

        using (env.Tenants.UseSystem()) await env.Admin.UpsertRuleAsync(HighLatency() with { NoDataIsBreach = true });
        Assert.NotNull(await metronome.TriggerAsync("lens:alerts"));                                            // no ambient tenant here: the job enters the system context itself
        Assert.Single(env.Notifier.Sent);
    }
}

public class RetentionTests
{
    [Fact]
    public async Task Retention_deletes_data_older_than_each_streams_policy()
    {
        await using var env = new Env(configure: o => { o.LogRetention = TimeSpan.FromDays(30); o.SpanRetention = TimeSpan.FromDays(14); o.MetricRetention = TimeSpan.FromDays(90); });
        await env.StartAsync();
        env.Ingest.TryLog(env.Log("Error", "old log", ago: TimeSpan.FromDays(31))); env.Ingest.TryLog(env.Log("Error", "fresh log", ago: TimeSpan.FromDays(29)));
        env.Ingest.TryRecordSpan(new SpanRecord("t", "old", null, "s", "api", env.Ago(TimeSpan.FromDays(15)), TimeSpan.FromMilliseconds(1)));
        env.Ingest.TryRecordSpan(new SpanRecord("t", "new", null, "s", "api", env.Ago(TimeSpan.FromDays(13)), TimeSpan.FromMilliseconds(1)));
        env.Ingest.TryRecordMetric(env.Metric("m", 1, TimeSpan.FromDays(91))); env.Ingest.TryRecordMetric(env.Metric("m", 2, TimeSpan.FromDays(89)));
        await env.Flush();
        using var _ = env.Tenants.UseSystem();

        var removed = await env.Admin.RunRetentionAsync();
        Assert.Equal((1, 1, 1), (removed[LensStreams.Logs], removed[LensStreams.Spans], removed[LensStreams.Metrics]));
        Assert.Equal(["fresh log"], (await env.Query.SearchLogsAsync(new LogQuery())).Entries.Select(e => e.Message));
        Assert.Equal(["new"], (await env.Query.GetTraceAsync("t"))!.Spans.Select(s => s.SpanId));
        Assert.Equal(1, await env.Backend.CountAsync("_platform", LensStreams.Metrics));
        Assert.All((await env.Admin.RunRetentionAsync()).Values, n => Assert.Equal(0, n));                     // idempotent
    }

    [Fact]
    public async Task Old_data_is_offered_to_the_archive_sink_before_deletion_and_a_failing_sink_prevents_deletion()
    {
        await using var env = new Env(archive: true);
        await env.StartAsync();
        for (var n = 0; n < 5; n++) env.Ingest.TryLog(env.Log("Error", $"old {n}", ago: TimeSpan.FromDays(40 + n)));
        env.Ingest.TryLog(env.Log("Error", "fresh"));
        await env.Flush();
        using var _ = env.Tenants.UseSystem();

        env.Archive.Fail = true;
        var failed = await env.Admin.RunRetentionAsync();
        Assert.Equal(0, failed[LensStreams.Logs]);
        Assert.Equal(6, (await env.Query.SearchLogsAsync(new LogQuery())).Total);                              // nothing lost while cold storage is down

        env.Archive.Fail = false;
        var ok = await env.Admin.RunRetentionAsync();
        Assert.Equal(5, ok[LensStreams.Logs]);
        Assert.Equal(5, env.Archive.Archived[LensStreams.Logs].Count);
        Assert.All(env.Archive.Archived[LensStreams.Logs], d => Assert.StartsWith("old", (string)d["message"]!));
        Assert.Equal(1, (await env.Query.SearchLogsAsync(new LogQuery())).Total);
    }
}

public class BridgeTests
{
    [Fact]
    public async Task ILogger_output_flows_into_lens_but_lens_never_logs_about_itself()
    {
        await using var env = new Env(s => s.AddLensLogging(LogLevel.Warning), configure: o => o.ServiceName = "orders-api");
        await env.StartAsync();
        var provider = env.Sp.GetServices<ILoggerProvider>().Single(p => p.GetType().Name == "LensLoggerProvider");
        var app = provider.CreateLogger("MyApp.Orders");
        app.LogInformation("too chatty");
        app.LogWarning("slow query {Ms}ms", 850);
        app.LogError(new InvalidOperationException("kaput"), "handler failed");
        provider.CreateLogger("Lens.Something").LogError("loop!");
        provider.CreateLogger("Cistern.IndexWriter").LogError("loop!");
        await env.Flush();

        using var _ = env.Tenants.UseSystem();
        var page = await env.Query.SearchLogsAsync(new LogQuery());
        Assert.Equal(["handler failed", "slow query 850ms"], page.Entries.Select(e => e.Message).Order());
        Assert.All(page.Entries, e => Assert.Equal("orders-api", e.Service));
        Assert.Contains("kaput", page.Entries.Single(e => e.Level == "Error").Exception);
        Assert.Equal("MyApp.Orders", page.Entries[0].Attributes!["category"]);
    }

    [Fact]
    public async Task Activities_become_spans_with_their_trace_ids_and_tenant_tag()
    {
        await using var env = new Env(s => s.AddLensTracing(), configure: o => o.ServiceName = "api");
        await env.StartAsync();
        using var source = new ActivitySource("Lens.Tests");
        string traceId;
        using (var root = source.StartActivity("GET /orders"))
        {
            root!.SetTag("tenant.id", "acme");
            traceId = root.TraceId.ToString();
            using var child = source.StartActivity("db");
            child!.SetStatus(ActivityStatusCode.Error);
        }
        await env.Flush();
        using var _ = env.Tenants.UseSystem();
        var trace = await env.Query.GetTraceAsync(traceId);
        Assert.Equal(2, trace!.Spans.Count);
        Assert.True(trace.HasErrors);
        Assert.Equal("acme", trace.Spans.Single(s => s.Name == "GET /orders").Tenant);
        Assert.Equal("api", trace.Spans[0].Service);
    }

    [Fact]
    public async Task A_full_buffer_drops_telemetry_and_counts_it_rather_than_blocking()
    {
        // the writer is not started, so the buffer can only fill
        await using var env = new Env(s => s.AddCistern(o => { o.BatchSize = 5; o.BufferCapacity = 5; }));
        for (var n = 0; n < 12; n++) env.Ingest.TryLog(env.Log("Error", $"e{n}"));
        var stats = env.Ingest.Stats;
        Assert.Equal(12, stats.Accepted + stats.Dropped);
        Assert.True(stats.Dropped > 0 && stats.Accepted <= 5);
    }
}
