namespace Mediator.Core.Domain;

/// <summary>
/// The HTTP response DTO returned by the mediator after the correlated MX reply
/// has been captured from the vendor product's outbound queue.
/// </summary>
public sealed class MediationResponse
{
    /// <summary>
    /// The UETR that correlates this response to the original request.
    /// Also returned in the <c>X-Correlation-UETR</c> response header.
    /// </summary>
    public string Uetr { get; init; } = string.Empty;

    /// <summary>
    /// Raw ISO 20022 MX XML payload captured from the vendor's outbound queue.
    /// </summary>
    public string Payload { get; init; } = string.Empty;

    /// <summary>
    /// End-to-end latency measured from the moment the mediator published the
    /// inject message to the moment the capture consumer read the reply.
    /// Does not include HTTP serialisation overhead on either side.
    /// </summary>
    public TimeSpan Latency { get; init; }
}
