namespace Mediator.Core.Domain;

public readonly record struct BusMessage(ReadOnlyMemory<byte> Body, MessageFormat Format);
