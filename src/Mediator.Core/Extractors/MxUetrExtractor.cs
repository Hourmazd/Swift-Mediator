using System.Diagnostics.CodeAnalysis;
using System.Xml;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Validation;

namespace Mediator.Core.Extractors;

// Namespace-agnostic streaming extractor: finds the first <UETR> element by local name.
// Does NOT validate the full ISO 20022 schema.
public sealed class MxUetrExtractor : IUetrExtractor
{
    private static readonly XmlReaderSettings ReaderSettings = new()
    {
        DtdProcessing = DtdProcessing.Prohibit,
        XmlResolver = null,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
        Async = false,
    };

    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? uetr)
    {
        uetr = null;
        if (format != MessageFormat.Mx) return false;
        if (message.IsEmpty) return false;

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
            return false;
        }

        return false;
    }
}
