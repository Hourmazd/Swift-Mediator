using System.Diagnostics.CodeAnalysis;
using System.Text.RegularExpressions;

namespace Mediator.Core.Validation;

/// <summary>
/// Validates and normalises UETR (Unique End-to-end Transaction Reference) values.
/// </summary>
/// <remarks>
/// <para>
/// A UETR is a UUID version 4 with the following structural constraints:
/// <list type="bullet">
///   <item><description>Version nibble (13th hex digit) must be <c>4</c>.</description></item>
///   <item><description>Variant nibble (17th hex digit) must be in <c>{8, 9, a, b}</c>.</description></item>
///   <item><description>Standard UUID hyphen-delimited format: <c>xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx</c>.</description></item>
/// </list>
/// </para>
/// <para>
/// SWIFT mandates that UETRs travel unchanged through MT→MX transformation, which
/// makes them the only reliable cross-format correlation key in this mediator.
/// </para>
/// </remarks>
public static partial class UetrValidator
{
    /// <summary>
    /// Source-generated compiled regex for UUID v4 matching. Case-insensitive so
    /// that uppercase input is accepted and normalised to lowercase by
    /// <see cref="TryNormalize"/>.
    /// </summary>
    [GeneratedRegex(
        @"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex UuidV4Regex();

    /// <summary>
    /// Validates <paramref name="input"/> as a UUID v4 and, if valid, returns it
    /// normalised to lowercase in <paramref name="normalized"/>.
    /// </summary>
    /// <param name="input">The raw UETR string to validate (may be mixed case or null).</param>
    /// <param name="normalized">
    /// When the method returns <see langword="true"/>, the lowercase-normalised UETR
    /// ready for use as a dictionary key or backplane channel name.
    /// <see langword="null"/> on failure.
    /// </param>
    /// <returns>
    /// <see langword="true"/> if <paramref name="input"/> is a well-formed UUID v4;
    /// <see langword="false"/> if it is <see langword="null"/>, empty, or does not
    /// match the UUID v4 pattern (wrong version, wrong variant, wrong length, etc.).
    /// </returns>
    public static bool TryNormalize(string? input, [NotNullWhen(true)] out string? normalized)
    {
        if (string.IsNullOrEmpty(input))
        {
            normalized = null;
            return false;
        }

        var lower = input.ToLowerInvariant();
        if (!UuidV4Regex().IsMatch(lower))
        {
            normalized = null;
            return false;
        }

        normalized = lower;
        return true;
    }
}
