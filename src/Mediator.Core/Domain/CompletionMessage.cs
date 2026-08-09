namespace Mediator.Core.Domain;

/// <summary>
/// The completion signal broadcast over <see cref="Abstractions.ICompletionBackplane"/>
/// when a capture consumer reads a reply from the shared capture queue.
/// </summary>
/// <remarks>
/// <para>
/// Every mediator instance subscribes to the backplane. On receiving a
/// <see cref="CompletionMessage"/>, each instance checks its own in-memory pending
/// dictionary: if the <see cref="Uetr"/> matches a local entry the
/// <c>TaskCompletionSource</c> is resolved; otherwise the message is ignored.
/// </para>
/// <para>
/// The full <see cref="Payload"/> is included so the owning instance can return
/// the captured MX reply to the HTTP caller without an extra round-trip to Redis
/// or another store.
/// </para>
/// </remarks>
/// <param name="Uetr">
/// Normalised (lowercase) UETR extracted from the captured MX message.
/// Used as the dictionary key on every instance.
/// </param>
/// <param name="Payload">Raw bytes of the captured MX reply.</param>
/// <param name="CapturedUtcTicks">
/// <see cref="DateTime.UtcNow"/> ticks at the moment the capture consumer read
/// the message, used to compute end-to-end latency.
/// </param>
public readonly record struct CompletionMessage(
    string Uetr,
    ReadOnlyMemory<byte> Payload,
    long CapturedUtcTicks);
