using System.Diagnostics.CodeAnalysis;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Core.Extractors;

public sealed class CompositeCorrelationKeyExtractor : ICorrelationKeyExtractor, IInjectKeyExtractor, ICaptureKeyExtractor
{
    private readonly IReadOnlyList<ICorrelationKeyExtractor> _extractors;

    public CompositeCorrelationKeyExtractor(IEnumerable<ICorrelationKeyExtractor> extractors)
    {
        _extractors = extractors.ToList();
    }

    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? key)
    {
        foreach (var extractor in _extractors)
        {
            if (extractor.TryExtract(message, format, out key))
                return true;
        }

        key = null;
        return false;
    }
}
