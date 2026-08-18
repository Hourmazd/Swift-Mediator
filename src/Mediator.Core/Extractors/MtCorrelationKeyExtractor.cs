using System.Diagnostics.CodeAnalysis;
using System.Text;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Core.Extractors;

public sealed class MtCorrelationKeyExtractor : ICorrelationKeyExtractor
{
    private readonly ReadOnlyMemory<byte> _prefix;

    public MtCorrelationKeyExtractor(string fieldTag)
    {
        _prefix = Encoding.ASCII.GetBytes($"{{{fieldTag}:");
    }

    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? key)
    {
        key = null;
        if (format != MessageFormat.Mt) return false;
        if (message.IsEmpty) return false;

        int idx = message.IndexOf(_prefix.Span);
        if (idx < 0) return false;

        ReadOnlySpan<byte> rest = message[(idx + _prefix.Length)..];
        int closeIdx = rest.IndexOf((byte)'}');
        if (closeIdx <= 0) return false;

        string candidate = Encoding.ASCII.GetString(rest[..closeIdx]).Trim();
        if (string.IsNullOrEmpty(candidate)) return false;

        key = candidate.ToLowerInvariant();
        return true;
    }
}
