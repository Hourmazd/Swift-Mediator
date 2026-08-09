using FluentAssertions;
using Mediator.Core.Validation;
using Xunit;

namespace Mediator.Tests.Validation;

/// <summary>
/// Unit tests for <see cref="UetrValidator.TryNormalize"/>, covering UUID v4
/// structural rules (version nibble, variant nibble), case normalisation, and
/// rejection of null/empty/malformed inputs.
/// </summary>
public sealed class UetrValidatorTests
{
    [Fact]
    public void TryNormalize_ValidLowercase_ReturnsTrue()
    {
        var ok = UetrValidator.TryNormalize("e23a4928-879e-4e44-b049-59eb16361a49", out var normalized);
        ok.Should().BeTrue();
        normalized.Should().Be("e23a4928-879e-4e44-b049-59eb16361a49");
    }

    [Fact]
    public void TryNormalize_ValidUppercase_ReturnsTrueAndNormalizesToLower()
    {
        var ok = UetrValidator.TryNormalize("E23A4928-879E-4E44-B049-59EB16361A49", out var normalized);
        ok.Should().BeTrue();
        normalized.Should().Be("e23a4928-879e-4e44-b049-59eb16361a49");
    }

    [Theory]
    [InlineData("8,9,a,b")]
    [InlineData("e23a4928-879e-4e44-8049-59eb16361a49")] // variant 8 — valid
    [InlineData("e23a4928-879e-4e44-9049-59eb16361a49")] // variant 9 — valid
    [InlineData("e23a4928-879e-4e44-a049-59eb16361a49")] // variant a — valid
    [InlineData("e23a4928-879e-4e44-b049-59eb16361a49")] // variant b — valid
    public void TryNormalize_AllValidVariants_ReturnsTrue(string uetr)
    {
        // Skip the non-UUID header row
        if (!uetr.Contains('-')) return;
        UetrValidator.TryNormalize(uetr, out _).Should().BeTrue();
    }

    [Fact]
    public void TryNormalize_WrongVersion_ReturnsFalse()
    {
        // Version 3 instead of 4
        var ok = UetrValidator.TryNormalize("e23a4928-879e-3e44-b049-59eb16361a49", out _);
        ok.Should().BeFalse();
    }

    [Fact]
    public void TryNormalize_WrongVariant_ReturnsFalse()
    {
        // Variant c is out of {8,9,a,b}
        var ok = UetrValidator.TryNormalize("e23a4928-879e-4e44-c049-59eb16361a49", out _);
        ok.Should().BeFalse();
    }

    [Fact]
    public void TryNormalize_UuidV1_ReturnsFalse()
    {
        // Version 1 UUID
        var ok = UetrValidator.TryNormalize("6ba7b810-9dad-11d1-80b4-00c04fd430c8", out _);
        ok.Should().BeFalse();
    }

    [Fact]
    public void TryNormalize_NotAUuid_ReturnsFalse()
    {
        var ok = UetrValidator.TryNormalize("not-a-uuid-at-all", out _);
        ok.Should().BeFalse();
    }

    [Fact]
    public void TryNormalize_Null_ReturnsFalse()
    {
        var ok = UetrValidator.TryNormalize(null, out var normalized);
        ok.Should().BeFalse();
        normalized.Should().BeNull();
    }

    [Fact]
    public void TryNormalize_Empty_ReturnsFalse()
    {
        var ok = UetrValidator.TryNormalize(string.Empty, out _);
        ok.Should().BeFalse();
    }

    [Fact]
    public void TryNormalize_TooShort_ReturnsFalse()
    {
        var ok = UetrValidator.TryNormalize("e23a4928-879e-4e44-b049", out _);
        ok.Should().BeFalse();
    }

    [Fact]
    public void TryNormalize_WhenFalse_NormalizedIsNull()
    {
        var ok = UetrValidator.TryNormalize("bad-input", out var normalized);
        ok.Should().BeFalse();
        normalized.Should().BeNull();
    }
}
