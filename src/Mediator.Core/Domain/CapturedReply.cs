namespace Mediator.Core.Domain;

/// <summary>
/// The result delivered to the HTTP handler after its correlated MX reply has been
/// captured and routed back through the completion backplane.
/// </summary>
/// <remarks>
/// This is what the <c>TaskCompletionSource&lt;CapturedReply&gt;</c> inside
/// <see cref="Domain.PendingRequest"/> resolves with. It carries everything the API
/// layer needs to build the HTTP response: the UETR for the
/// <c>X-Correlation-UETR</c> header, the raw MX payload, and the capture timestamp
/// for latency calculation.
/// </remarks>
/// <param name="Uetr">Normalised UETR identifying the completed transaction.</param>
/// <param name="Payload">Raw bytes of the captured ISO 20022 MX reply.</param>
/// <param name="CapturedUtcTicks">
/// UTC ticks at the moment the capture consumer read the message from the queue.
/// </param>
public readonly record struct CapturedReply(
    string Uetr,
    ReadOnlyMemory<byte> Payload,
    long CapturedUtcTicks);
