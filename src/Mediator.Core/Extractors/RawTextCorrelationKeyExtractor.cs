using System.Diagnostics.CodeAnalysis;
using System.Text;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Core.Extractors;

public sealed class RawTextCorrelationKeyExtractor : ICorrelationKeyExtractor
{
    private readonly byte[] _openTag;
    private readonly byte[] _openTagPrefixed;

    public RawTextCorrelationKeyExtractor(string elementName)
    {
        _openTag = Encoding.UTF8.GetBytes("<" + elementName + ">");
        _openTagPrefixed = Encoding.UTF8.GetBytes(":" + elementName + ">");
    }

    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? key)
    {
        key = null;
        if (message.IsEmpty || format != MessageFormat.Mx) return false;

        int valueStart = FindValueStart(message);
        if (valueStart < 0) return false;

        var remaining = message[valueStart..];
        int valueEnd = remaining.IndexOf((byte)'<');
        if (valueEnd <= 0) return false;

        var value = Encoding.UTF8.GetString(remaining[..valueEnd]).Trim();
        if (string.IsNullOrEmpty(value)) return false;

        key = value.ToLowerInvariant();
        return true;
    }

    private int FindValueStart(ReadOnlySpan<byte> message)
    {
        int idx = message.IndexOf(_openTag);
        if (idx >= 0) return idx + _openTag.Length;

        idx = message.IndexOf(_openTagPrefixed);
        if (idx >= 0) return idx + _openTagPrefixed.Length;

        return -1;
    }
}
