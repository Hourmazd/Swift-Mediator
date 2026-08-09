namespace Mediator.Core.Domain;

// Backplane transport carrying enough data for any instance to complete a pending TCS.
public readonly record struct CompletionMessage(
    string Uetr,
    ReadOnlyMemory<byte> Payload,
    long CapturedUtcTicks);
