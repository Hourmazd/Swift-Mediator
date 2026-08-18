namespace Mediator.Core.Domain;

public readonly record struct CapturedReply(
    string CorrelationKey,
    ReadOnlyMemory<byte> Payload,
    long CapturedUtcTicks);
