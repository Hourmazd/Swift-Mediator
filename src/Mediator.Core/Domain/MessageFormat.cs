namespace Mediator.Core.Domain;

/// <summary>
/// Identifies the wire format of a message exchanged with the vendor product.
/// </summary>
/// <remarks>
/// The mediator supports mixed inject traffic: the load tool specifies the format
/// per request. The capture side always expects <see cref="Mx"/> output because
/// the vendor product transforms any inbound message and emits ISO 20022.
/// </remarks>
public enum MessageFormat
{
    /// <summary>
    /// SWIFT FIN MT format — ASCII block-structured text (e.g. MT 541, MT 103).
    /// The UETR lives in Block 3, Field 121: <c>{3:{121:&lt;uetr&gt;}}</c>.
    /// </summary>
    Mt,

    /// <summary>
    /// ISO 20022 MX format — UTF-8 XML (e.g. pacs.008, sese.023).
    /// The UETR lives in the <c>&lt;UETR&gt;</c> element, extracted by local-name
    /// regardless of namespace or parent path.
    /// </summary>
    Mx,
}
