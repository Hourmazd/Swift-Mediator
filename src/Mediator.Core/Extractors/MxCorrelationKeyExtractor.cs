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

    private static readonly HashSet<string> DefaultAncestorExclusions =
        new(StringComparer.Ordinal) { "Rltd", "Related", "OrgnlBizMsgIdr" };

    private readonly string _elementName;
    private readonly HashSet<string> _ancestorExclusions;

    public MxCorrelationKeyExtractor(string elementName, IEnumerable<string>? ancestorExclusions = null)
    {
        _elementName = elementName;
        _ancestorExclusions = ancestorExclusions is null
            ? DefaultAncestorExclusions
            : new HashSet<string>(ancestorExclusions, StringComparer.Ordinal);
    }

    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? key)
    {
        key = null;
        if (message.IsEmpty) return false;

        using var stream = new MemoryStream(message.ToArray());
        try
        {
            using var reader = XmlReader.Create(stream, ReaderSettings);
            var ancestors = new Stack<string>();

            while (reader.Read())
            {
                switch (reader.NodeType)
                {
                    case XmlNodeType.Element:
                        var isEmpty = reader.IsEmptyElement;
                        if (reader.LocalName == _elementName && !isEmpty && !IsExcluded(ancestors))
                        {
                            string candidate = reader.ReadElementContentAsString();
                            if (!string.IsNullOrWhiteSpace(candidate))
                            {
                                key = candidate.Trim().ToLowerInvariant();
                                return true;
                            }
                            // empty value: ReadElementContentAsString consumed EndElement; don't push
                        }
                        else if (!isEmpty)
                        {
                            ancestors.Push(reader.LocalName);
                        }
                        break;

                    case XmlNodeType.EndElement:
                        if (ancestors.Count > 0)
                            ancestors.Pop();
                        break;
                }
            }
        }
        catch (XmlException)
        {
            return false;
        }

        return false;
    }

    private bool IsExcluded(Stack<string> ancestors)
    {
        foreach (var ancestor in ancestors)
        {
            if (_ancestorExclusions.Contains(ancestor))
                return true;
        }
        return false;
    }
}
