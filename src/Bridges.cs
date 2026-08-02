using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Lens;

/// <summary>Forwards <see cref="ILogger"/> output (Warning and above by default) into Lens. Non-blocking and lossy under overload; never logs about itself.</summary>
internal sealed class LensLoggerProvider(IServiceProvider services, LogLevel minimum) : ILoggerProvider
{
    // resolved on first use, not at construction: the logger factory builds its providers while building the very services (Cistern's writer) that Lens ingest depends on
    private readonly Lazy<ILensIngest> _ingest = new(() => services.GetRequiredService<ILensIngest>());
    private readonly Lazy<string> _service = new(() => services.GetRequiredService<IOptions<LensOptions>>().Value.ServiceName);
    private readonly Lazy<TimeProvider> _time = new(() => services.GetRequiredService<TimeProvider>());

    public ILogger CreateLogger(string categoryName) => new LensLogger(categoryName, _ingest, _service, _time, minimum);
    public void Dispose() { }

    private sealed class LensLogger(string category, Lazy<ILensIngest> ingest, Lazy<string> service, Lazy<TimeProvider> time, LogLevel minimum) : ILogger
    {
        private readonly bool _ignore = category.StartsWith("Lens", StringComparison.Ordinal) || category.StartsWith("Cistern", StringComparison.Ordinal);   // never feed our own logs back in

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel level) => !_ignore && level >= minimum && level != LogLevel.None;

        public void Log<TState>(LogLevel level, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(level)) return;
            var activity = Activity.Current;
            ingest.Value.TryLog(new LogEntry(time.Value.GetUtcNow(), level.ToString(), formatter(state, exception), service.Value)
            {
                Exception = exception?.ToString(), TraceId = activity?.TraceId.ToString(), SpanId = activity?.SpanId.ToString(),
                Tenant = activity?.GetTagItem("tenant.id")?.ToString(),
                Attributes = new Dictionary<string, string> { ["category"] = category },
            });
        }
    }
}

/// <summary>Captures finished <see cref="Activity"/> spans (from any ActivitySource) as Lens spans.</summary>
internal sealed class LensTracingHost(ILensIngest ingest, IOptions<LensOptions> options) : IHostedService
{
    private ActivityListener? _listener;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        var service = options.Value.ServiceName;
        _listener = new ActivityListener
        {
            ShouldListenTo = _ => true,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = a =>
            {
                ingest.TryRecordSpan(new SpanRecord(a.TraceId.ToString(), a.SpanId.ToString(), a.ParentSpanId == default ? null : a.ParentSpanId.ToString(), a.DisplayName, service, a.StartTimeUtc, a.Duration,
                    a.Status == ActivityStatusCode.Error)
                {
                    Tenant = a.GetTagItem("tenant.id")?.ToString(),
                    Attributes = a.Tags.Where(t => t.Value is not null).Take(20).ToDictionary(t => t.Key, t => t.Value!),
                });
            },
        };
        ActivitySource.AddActivityListener(_listener);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) { _listener?.Dispose(); return Task.CompletedTask; }
}
