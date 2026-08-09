using Mediator.Api.Options;
using Mediator.Core.Abstractions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Mediator.Api.Services;

public sealed class ReadinessHealthCheck : IHealthCheck
{
    private readonly IRequestReplyCorrelator _correlator;
    private readonly IOptions<MediatorOptions> _options;
    private readonly IMessageBus _bus;
    private readonly ICompletionBackplane _backplane;

    public ReadinessHealthCheck(
        IRequestReplyCorrelator correlator,
        IOptions<MediatorOptions> options,
        IMessageBus bus,
        ICompletionBackplane backplane)
    {
        _correlator = correlator;
        _options = options;
        _bus = bus;
        _backplane = backplane;
    }

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        if (!_bus.IsReady)
            return Task.FromResult(HealthCheckResult.Unhealthy("Bus not connected."));

        if (!_backplane.IsReady)
            return Task.FromResult(HealthCheckResult.Unhealthy("Backplane not connected."));

        var count = _correlator.PendingCount;
        var max = _options.Value.MaxPendingRequests;
        return count < max
            ? Task.FromResult(HealthCheckResult.Healthy())
            : Task.FromResult(HealthCheckResult.Unhealthy($"Saturated: {count}/{max} pending"));
    }
}
