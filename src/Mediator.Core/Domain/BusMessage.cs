namespace Mediator.Core.Domain;

/// <summary>
/// Represents a raw message travelling on the message bus — either an outbound
/// inject message sent to the vendor product, or a captured inbound reply.
/// </summary>
/// <remarks>
/// <para>
/// The body is kept as <see cref="ReadOnlyMemory{T}"/> of bytes so it can be passed
/// through the hot path without copying. Callers are responsible for ensuring the
/// underlying buffer remains alive for the lifetime of this value.
/// </para>
/// <para>
/// No broker-specific headers or routing information are carried here; each
/// <see cref="IMessageBus"/> implementation maps destination and routing internally.
/// </para>
/// </remarks>
/// <param name="Body">Raw message bytes in the encoding appropriate for <paramref name="Format"/>.</param>
/// <param name="Format">Wire format of the message, used to select the correct UETR extractor.</param>
public readonly record struct BusMessage(ReadOnlyMemory<byte> Body, MessageFormat Format);
