using System.Diagnostics.CodeAnalysis;
using System.Text.RegularExpressions;

namespace Mediator.Core.Validation;

public static partial class UetrValidator
{
    // UUID v4: version nibble = 4, variant nibble ∈ {8,9,a,b}
    [GeneratedRegex(
        @"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex UuidV4Regex();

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
