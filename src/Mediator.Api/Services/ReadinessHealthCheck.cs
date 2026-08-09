using Mediator.Api.Options;
using Mediator.Core.Abstractions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Mediator.Api.Services;

public sealed class ReadinessHealthCheck : IHealthCheck
{
    private readonly IRequestReplyCorrelator _correlator;
    private readonly IOptions<MediatorOptions> _options;

    public ReadinessHealthCheck(IRequestReplyCorrelator correlator, IOptions<MediatorOptions> options)
    {
        _correlator = correlator;
        _options = options;
    }

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var count = _correlator.PendingCount;
        var max = _options.Value.MaxPendingRequests;
        return count < max
            ? Task.FromResult(HealthCheckResult.Healthy())
            : Task.FromResult(HealthCheckResult.Unhealthy($"Saturated: {count}/{max} pending"));
    }
}
