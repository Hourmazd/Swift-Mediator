namespace Mediator.Core.Domain;

public readonly record struct CompletionMessage(
    string Uetr,
    ReadOnlyMemory<byte> Payload,
    long CapturedUtcTicks);
