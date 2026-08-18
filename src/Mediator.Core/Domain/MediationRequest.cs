namespace Mediator.Core.Domain;

public sealed class MediationRequest
{
    public string Payload { get; init; } = string.Empty;

    public string? Format { get; init; }

    public TimeSpan? Timeout { get; init; }
}
