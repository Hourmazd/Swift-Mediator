using System.Diagnostics.CodeAnalysis;
using System.Text;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Validation;

namespace Mediator.Core.Extractors;

// Targeted extractor: finds {121:<value>} anywhere in the MT message bytes.
// Does NOT parse the full MT block structure.
public sealed class MtUetrExtractor : IUetrExtractor
{
    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? uetr)
    {
        uetr = null;
        if (format != MessageFormat.Mt) return false;
        if (message.IsEmpty) return false;

        // MT is ASCII — scan for {121: as bytes
        ReadOnlySpan<byte> prefix = "{121:"u8;
        int idx = message.IndexOf(prefix);
        if (idx < 0) return false;

        ReadOnlySpan<byte> rest = message[(idx + prefix.Length)..];
        int closeIdx = rest.IndexOf((byte)'}');
        if (closeIdx <= 0) return false;

        string candidate = Encoding.ASCII.GetString(rest[..closeIdx]).Trim();
        return UetrValidator.TryNormalize(candidate, out uetr);
    }
}
