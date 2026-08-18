namespace Mediator.Core.Domain;

public readonly record struct CompletionMessage(
    string CorrelationKey,
    ReadOnlyMemory<byte> Payload,
    long CapturedUtcTicks);
