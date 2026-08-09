using System.Diagnostics.CodeAnalysis;
using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface IUetrExtractor
{
    bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? uetr);
}
