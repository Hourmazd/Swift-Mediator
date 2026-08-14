using Mediator.Api.Options;
using Mediator.Core.Abstractions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Mediator.Api.Services;

public sealed class ReadinessHealthCheck : IHealthCheck
{
    private readonly IRequestReplyCorrelator _correlator;
    private readonly IOptions<MediatorOptions> _options;
    private readonly IOptions<BusOptions> _busOptions;
    private readonly IOptions<BackplaneOptions> _backplaneOptions;
    private readonly IInjectBus _injectBus;
    private readonly ICaptureBus _captureBus;
    private readonly ICompletionBackplane _backplane;

    public ReadinessHealthCheck(
        IRequestReplyCorrelator correlator,
        IOptions<MediatorOptions> options,
        IOptions<BusOptions> busOptions,
        IOptions<BackplaneOptions> backplaneOptions,
        IInjectBus injectBus,
        ICaptureBus captureBus,
        ICompletionBackplane backplane)
    {
        _correlator = correlator;
        _options = options;
        _busOptions = busOptions;
        _backplaneOptions = backplaneOptions;
        _injectBus = injectBus;
        _captureBus = captureBus;
        _backplane = backplane;
    }

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var opts = _busOptions.Value;
        if (opts.EffectiveInjectProvider != BusProvider.InMemory && !_injectBus.IsReady)
            return Task.FromResult(HealthCheckResult.Unhealthy("Inject bus not connected."));
        if (opts.EffectiveCaptureProvider != BusProvider.InMemory && !_captureBus.IsReady)
            return Task.FromResult(HealthCheckResult.Unhealthy("Capture bus not connected."));

        if (_backplaneOptions.Value.Provider != BackplaneProvider.InProcess && !_backplane.IsReady)
            return Task.FromResult(HealthCheckResult.Unhealthy("Backplane not connected."));

        var count = _correlator.PendingCount;
        var max = _options.Value.MaxPendingRequests;
        return count < max
            ? Task.FromResult(HealthCheckResult.Healthy())
            : Task.FromResult(HealthCheckResult.Unhealthy($"Saturated: {count}/{max} pending"));
    }
}
