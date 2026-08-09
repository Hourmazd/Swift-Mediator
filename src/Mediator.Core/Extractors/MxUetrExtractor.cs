using System.Diagnostics.CodeAnalysis;
using System.Xml;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Validation;

namespace Mediator.Core.Extractors;

/// <summary>
/// Extracts the UETR from an ISO 20022 MX message by streaming the XML and
/// matching the <c>UETR</c> element by local name, independent of namespace.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Format targeted:</strong> ISO 20022 MX — UTF-8 XML. Works for any
/// message type (pacs.008, sese.023, seev.031, etc.) and any namespace version
/// because it matches the element local name only.
/// </para>
/// <para>
/// <strong>Design decision — streaming XmlReader, not DOM:</strong>
/// <see cref="XmlReader"/> reads forward-only without building an in-memory tree,
/// which is appropriate for potentially large MX documents. The reader stops as
/// soon as the first <c>&lt;UETR&gt;</c> element is encountered.
/// </para>
/// <para>
/// <strong>Security:</strong> DTD processing and external XML resolver are both
/// disabled to prevent XXE (XML External Entity) attacks.
/// </para>
/// </remarks>
public sealed class MxUetrExtractor : IUetrExtractor
{
    /// <summary>
    /// Shared reader settings: DTD prohibited, external resolver disabled,
    /// comments and PIs ignored for efficiency.
    /// </summary>
    private static readonly XmlReaderSettings ReaderSettings = new()
    {
        DtdProcessing = DtdProcessing.Prohibit,
        XmlResolver = null,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
        Async = false,
    };

    /// <summary>
    /// Attempts to extract the UETR from an ISO 20022 MX XML message.
    /// Returns <see langword="false"/> immediately when <paramref name="format"/>
    /// is not <see cref="MessageFormat.Mx"/>.
    /// </summary>
    /// <param name="message">Raw UTF-8 bytes of the MX XML document.</param>
    /// <param name="format">Must be <see cref="MessageFormat.Mx"/>; any other value returns <see langword="false"/>.</param>
    /// <param name="uetr">Extracted and normalised UETR, or <see langword="null"/> on failure.</param>
    /// <returns>
    /// <see langword="true"/> if a well-formed UUID v4 was found in a
    /// <c>&lt;UETR&gt;</c> element; <see langword="false"/> if the format is wrong,
    /// the element is absent, the XML is malformed, or the value is not a valid UUID v4.
    /// </returns>
    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? uetr)
    {
        uetr = null;
        if (format != MessageFormat.Mx) return false;
        if (message.IsEmpty) return false;

        // ToArray() is required because XmlReader needs a Stream, not a Span.
        // This allocation is acceptable: the capture path is not on the HTTP hot path.
        using var stream = new MemoryStream(message.ToArray());
        try
        {
            using var reader = XmlReader.Create(stream, ReaderSettings);
            while (reader.Read())
            {
                if (reader.NodeType == XmlNodeType.Element && reader.LocalName == "UETR")
                {
                    string candidate = reader.ReadElementContentAsString();
                    return UetrValidator.TryNormalize(candidate, out uetr);
                }
            }
        }
        catch (XmlException)
        {
            // Malformed XML — treat as extraction failure.
            return false;
        }

        return false;
    }
}
