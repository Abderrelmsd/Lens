using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Bedrock;
using Cistern;
using Metronome;

namespace Lens;

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers Lens: ingest, ops-only query/admin, alert evaluation and retention. Requires Cistern + Strata (storage), Bedrock (tenant context) and Mesh; the scheduled
    /// jobs (<c>lens:alerts</c>, <c>lens:retention</c>) need Metronome. Access needs the Bedrock system context — see <see cref="ILensAccessPolicy"/>.
    /// </summary>
    public static IServiceCollection AddLens(this IServiceCollection services, Action<LensOptions>? configure = null)
    {
        var o = services.AddOptions<LensOptions>();
        if (configure is not null) o.Configure(configure);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<LensOptions>, LensOptionsValidator>());
        services.AddOptionsWithValidateOnStart<LensOptions>();

        foreach (var c in LensCollections.All) services.AddCisternCollection(c);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<ILensAccessPolicy, SystemContextAccessPolicy>();
        services.TryAddSingleton<LensGuard>();
        services.TryAddSingleton<ILensRuleStore, InMemoryLensRuleStore>();
        services.TryAddSingleton<ILensIngest, LensIngest>();
        services.TryAddSingleton<LensQueryService>();
        services.TryAddSingleton<ILensQuery>(sp => sp.GetRequiredService<LensQueryService>());
        services.TryAddSingleton<AlertEvaluator>();
        services.TryAddSingleton<ILensAdmin, LensAdminService>();
        services.AddHostedService<RuleSeeder>();

        // scheduled jobs run as the platform itself: explicit system context, never a tenant
        services.AddScheduledJob("lens:alerts", "* * * * *", async (ctx, ct) =>
        {
            using var _ = ctx.Services.GetRequiredService<ITenantContextAccessor>().UseSystem();
            await ctx.Services.GetRequiredService<ILensAdmin>().EvaluateAlertsAsync(ct);
        });
        services.AddScheduledJob("lens:retention", "17 3 * * *", async (ctx, ct) =>
        {
            using var _ = ctx.Services.GetRequiredService<ITenantContextAccessor>().UseSystem();
            await ctx.Services.GetRequiredService<ILensAdmin>().RunRetentionAsync(ct);
        });
        return services;
    }

    /// <summary>Forwards ILogger output at or above <paramref name="minimum"/> to Lens.</summary>
    public static IServiceCollection AddLensLogging(this IServiceCollection services, LogLevel minimum = LogLevel.Warning)
        => services.AddSingleton<ILoggerProvider>(sp => new LensLoggerProvider(sp, minimum));

    /// <summary>Captures finished Activity spans (ASP.NET Core, HttpClient, your own ActivitySources) as Lens spans.</summary>
    public static IServiceCollection AddLensTracing(this IServiceCollection services) => services.AddHostedService<LensTracingHost>();

    public static IServiceCollection AddLensAlertNotifier<T>(this IServiceCollection services) where T : class, ILensAlertNotifier => services.AddSingleton<ILensAlertNotifier, T>();
    public static IServiceCollection AddLensArchiveSink<T>(this IServiceCollection services) where T : class, ILensArchiveSink => services.AddSingleton<ILensArchiveSink, T>();
    public static IServiceCollection AddLensAccessPolicy<T>(this IServiceCollection services) where T : class, ILensAccessPolicy => services.Replace(ServiceDescriptor.Singleton<ILensAccessPolicy, T>());
}

/// <summary>Loads rules from options into the store at startup.</summary>
internal sealed class RuleSeeder(ILensRuleStore store, IOptions<LensOptions> options) : Microsoft.Extensions.Hosting.IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken) { foreach (var r in options.Value.Rules) await store.UpsertAsync(r, cancellationToken); }
    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
