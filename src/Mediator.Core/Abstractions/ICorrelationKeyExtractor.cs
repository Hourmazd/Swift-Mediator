using System.Diagnostics.CodeAnalysis;
using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface ICorrelationKeyExtractor
{
    bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? key);
}
