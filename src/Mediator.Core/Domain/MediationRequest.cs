namespace Mediator.Core.Domain;

/// <summary>
/// The inbound request DTO received by the mediator's HTTP endpoint.
/// </summary>
/// <remarks>
/// <para>
/// The caller (k6, JMeter, Gatling, etc.) is responsible for constructing the
/// complete <see cref="Payload"/> in the correct wire format before sending.
/// The mediator never builds or modifies the message body — it validates the
/// UETR, injects the payload verbatim, and awaits the correlated reply.
/// </para>
/// <para>
/// Traffic is expected to be a mixed MT/MX workload (e.g. 70 % MT, 30 % ISO 20022).
/// The <see cref="Format"/> field drives which UETR extractor is used for validation.
/// </para>
/// </remarks>
public sealed class MediationRequest
{
    /// <summary>
    /// The caller-supplied UETR (UUID v4, lowercase) used as the correlation key.
    /// Must be a well-formed UUID v4; the mediator rejects the request with HTTP 400
    /// if validation fails.
    /// </summary>
    public string Uetr { get; init; } = string.Empty;

    /// <summary>
    /// The raw message body to inject — either an ASCII MT string or UTF-8 MX XML,
    /// consistent with <see cref="Format"/>. The UETR embedded in the body must
    /// match <see cref="Uetr"/>; a mismatch is rejected with HTTP 400.
    /// </summary>
    public string Payload { get; init; } = string.Empty;

    /// <summary>
    /// Wire format of <see cref="Payload"/>. Defaults to <see cref="MessageFormat.Mt"/>.
    /// </summary>
    public MessageFormat Format { get; init; } = MessageFormat.Mt;

    /// <summary>
    /// Optional per-request timeout override. When <see langword="null"/> the
    /// configured default timeout is used.
    /// </summary>
    public TimeSpan? Timeout { get; init; }
}
