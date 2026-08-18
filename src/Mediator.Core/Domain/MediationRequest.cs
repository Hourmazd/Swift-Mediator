namespace Mediator.Core.Domain;

public sealed class MediationRequest
{
    public string CorrelationKey { get; init; } = string.Empty;

    public string Payload { get; init; } = string.Empty;

    public MessageFormat Format { get; init; } = MessageFormat.Mt;

    public TimeSpan? Timeout { get; init; }
}
