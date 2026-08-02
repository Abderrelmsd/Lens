using Microsoft.Extensions.Options;

namespace Lens;

public sealed class LensOptions
{
    public const string SectionName = "Lens";
    /// <summary>The Cistern tenant partition that holds all platform telemetry. Ordinary tenants never use this id.</summary>
    public string PlatformTenantId { get; set; } = "_platform";
    /// <summary>Recorded as the service on logs, spans and metrics captured by the logging/tracing bridges.</summary>
    public string ServiceName { get; set; } = "app";
    public TimeSpan LogRetention { get; set; } = TimeSpan.FromDays(30);
    public TimeSpan SpanRetention { get; set; } = TimeSpan.FromDays(14);
    public TimeSpan MetricRetention { get; set; } = TimeSpan.FromDays(90);
    /// <summary>Metric points read per query (aggregation happens in Lens for v1).</summary>
    public int MaxMetricPoints { get; set; } = 20_000;
    public int MaxTraceSpans { get; set; } = 5_000;
    public List<AlertRule> Rules { get; set; } = [];
}

internal sealed class LensOptionsValidator : IValidateOptions<LensOptions>
{
    public ValidateOptionsResult Validate(string? name, LensOptions o)
    {
        var errors = new List<string>();
        if (string.IsNullOrWhiteSpace(o.PlatformTenantId)) errors.Add("PlatformTenantId is required.");
        if (o.LogRetention <= TimeSpan.Zero || o.SpanRetention <= TimeSpan.Zero || o.MetricRetention <= TimeSpan.Zero) errors.Add("Retention periods must be positive.");
        if (o.MaxMetricPoints is < 1 or > 100_000) errors.Add("MaxMetricPoints must be 1-100000.");
        foreach (var r in o.Rules) errors.AddRange(AlertEvaluator.Validate(r).Select(e => $"Rule '{r.Name}': {e}"));
        return errors.Count == 0 ? ValidateOptionsResult.Success : ValidateOptionsResult.Fail(errors);
    }
}
