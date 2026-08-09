using System.Diagnostics.CodeAnalysis;
using System.Text;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Validation;

namespace Mediator.Core.Extractors;

/// <summary>
/// Extracts the UETR from a SWIFT FIN MT message by scanning for Field 121 in
/// Block 3 of the user header.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Format targeted:</strong> SWIFT FIN MT — ASCII block-structured text.
/// Example Block 3 fragment: <c>{3:{103:TGT}{121:e23a4928-879e-4e44-b049-59eb16361a49}}</c>.
/// </para>
/// <para>
/// <strong>Design decision — targeted scan, not full MT parse:</strong>
/// Field 121 is unique within any MT message; scanning for the literal bytes
/// <c>{121:</c> and reading until the next <c>}</c> is both sufficient and more
/// resilient to real-world MT formatting variations than a full block parser.
/// </para>
/// <para>
/// <strong>Performance:</strong> operates directly on <see cref="ReadOnlySpan{T}"/>
/// of bytes using <c>MemoryExtensions.IndexOf</c> — zero heap allocations until a
/// candidate value is found and decoded.
/// </para>
/// </remarks>
public sealed class MtUetrExtractor : IUetrExtractor
{
    /// <summary>
    /// Attempts to extract the UETR from a SWIFT MT message.
    /// Returns <see langword="false"/> immediately when <paramref name="format"/>
    /// is not <see cref="MessageFormat.Mt"/>.
    /// </summary>
    /// <param name="message">Raw ASCII bytes of the MT message.</param>
    /// <param name="format">Must be <see cref="MessageFormat.Mt"/>; any other value returns <see langword="false"/>.</param>
    /// <param name="uetr">Extracted and normalised UETR, or <see langword="null"/> on failure.</param>
    /// <returns>
    /// <see langword="true"/> if a well-formed UUID v4 was found in Field 121;
    /// <see langword="false"/> otherwise.
    /// </returns>
    public bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? uetr)
    {
        uetr = null;
        if (format != MessageFormat.Mt) return false;
        if (message.IsEmpty) return false;

        // MT messages are ASCII — scan for the Field 121 prefix as raw bytes.
        ReadOnlySpan<byte> prefix = "{121:"u8;
        int idx = message.IndexOf(prefix);
        if (idx < 0) return false;

        // Read from the end of the prefix up to the closing brace.
        ReadOnlySpan<byte> rest = message[(idx + prefix.Length)..];
        int closeIdx = rest.IndexOf((byte)'}');
        if (closeIdx <= 0) return false;

        // UUID is ASCII, so a direct decode is safe and allocation-minimal.
        string candidate = Encoding.ASCII.GetString(rest[..closeIdx]).Trim();
        return UetrValidator.TryNormalize(candidate, out uetr);
    }
}
