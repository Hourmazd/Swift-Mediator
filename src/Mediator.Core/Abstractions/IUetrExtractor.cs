using System.Diagnostics.CodeAnalysis;
using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

/// <summary>
/// Extracts the UETR (Unique End-to-end Transaction Reference) from a raw message
/// body without performing full message parsing or schema validation.
/// </summary>
/// <remarks>
/// <para>
/// Two implementations exist: <see cref="Extractors.MtUetrExtractor"/> targets the
/// SWIFT FIN MT format (Block 3, Field 121) and
/// <see cref="Extractors.MxUetrExtractor"/> targets ISO 20022 MX XML (the
/// <c>&lt;UETR&gt;</c> element, matched by local name regardless of namespace).
/// </para>
/// <para>
/// Each implementation returns <see langword="false"/> immediately when
/// <paramref name="format"/> does not match the format it handles, so a caller can
/// try multiple extractors in sequence without error handling.
/// </para>
/// <para>
/// <strong>Performance note:</strong> implementations operate on
/// <see cref="ReadOnlySpan{T}"/> to avoid heap allocations on the hot capture path.
/// </para>
/// </remarks>
public interface IUetrExtractor
{
    /// <summary>
    /// Attempts to extract and normalise the UETR from <paramref name="message"/>.
    /// </summary>
    /// <param name="message">Raw message bytes (ASCII for MT, UTF-8 for MX).</param>
    /// <param name="format">
    /// Declared wire format of <paramref name="message"/>. The implementation
    /// returns <see langword="false"/> immediately if the format is not the one it handles.
    /// </param>
    /// <param name="uetr">
    /// When this method returns <see langword="true"/>, contains the extracted UETR
    /// normalised to lowercase. Otherwise <see langword="null"/>.
    /// </param>
    /// <returns>
    /// <see langword="true"/> if a well-formed UUID v4 UETR was found and extracted;
    /// <see langword="false"/> if the format is unrecognised, the field is absent,
    /// or the value is not a valid UUID v4.
    /// </returns>
    bool TryExtract(ReadOnlySpan<byte> message, MessageFormat format, [NotNullWhen(true)] out string? uetr);
}
