using System.Diagnostics.CodeAnalysis;
using System.Xml;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Core.Extractors;

public sealed class MxCorrelationKeyExtractor : ICorrelationKeyExtractor
{
    private static readonly XmlReaderSettings ReaderSettings = new()
    {
        DtdProcessing = DtdProcessing.Prohibit,
        XmlResolver = null,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
        Async = false,
    };

    private readonly string _elementName;

    public MxCorrelationKeyExtractor(string elementName)
    {
        _elementName = elementName;
    }

    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? key)
    {
        key = null;
        if (format != MessageFormat.Mx) return false;
        if (message.IsEmpty) return false;

        using var stream = new MemoryStream(message.ToArray());
        try
        {
            using var reader = XmlReader.Create(stream, ReaderSettings);
            while (reader.Read())
            {
                if (reader.NodeType == XmlNodeType.Element && reader.LocalName == _elementName)
                {
                    string candidate = reader.ReadElementContentAsString();
                    if (string.IsNullOrWhiteSpace(candidate)) return false;
                    key = candidate.Trim().ToLowerInvariant();
                    return true;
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
