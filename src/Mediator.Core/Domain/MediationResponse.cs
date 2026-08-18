namespace Mediator.Core.Domain;

public sealed class MediationResponse
{
    public string CorrelationKey { get; init; } = string.Empty;

    public string Payload { get; init; } = string.Empty;

    public TimeSpan Latency { get; init; }
}
