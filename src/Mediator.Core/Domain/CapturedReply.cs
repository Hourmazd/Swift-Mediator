namespace Mediator.Core.Domain;

public readonly record struct CapturedReply(
    string Uetr,
    ReadOnlyMemory<byte> Payload,
    long CapturedUtcTicks);
