using System.Text;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Xunit;

namespace Mediator.Tests.Extractors;

/// <summary>
/// Unit tests for <see cref="MtUetrExtractor"/>, covering Field 121 extraction from
/// representative MT block structures, case normalisation, malformed inputs, and
/// wrong-format rejection.
/// </summary>
public sealed class MtUetrExtractorTests
{
    private const string ValidUetr = "e23a4928-879e-4e44-b049-59eb16361a49";
    private readonly MtUetrExtractor _sut = new();

    private static ReadOnlySpan<byte> Bytes(string s) => Encoding.ASCII.GetBytes(s);

    [Fact]
    public void TryExtract_FullMtWithField121_ReturnsTrue()
    {
        var mt = $"{{1:F01BANKBEBB3030000001}}{{2:I103BANKDEFF3030N}}{{3:{{121:{ValidUetr}}}}}{{4:\r\n:20:REF001\r\n-}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var uetr).Should().BeTrue();
        uetr.Should().Be(ValidUetr);
    }

    [Fact]
    public void TryExtract_Block3WithMultipleTags_ReturnsTrue()
    {
        var mt = $"{{1:F01BANKBEBB3030000001}}{{3:{{103:TGT}}{{121:{ValidUetr}}}}}{{4:\r\n-}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var uetr).Should().BeTrue();
        uetr.Should().Be(ValidUetr);
    }

    [Fact]
    public void TryExtract_UppercaseUetr_NormalizesToLowercase()
    {
        const string upper = "E23A4928-879E-4E44-B049-59EB16361A49";
        var mt = $"{{3:{{121:{upper}}}}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var uetr).Should().BeTrue();
        uetr.Should().Be(ValidUetr);
    }

    [Fact]
    public void TryExtract_MinimalField121_ReturnsTrue()
    {
        var mt = $"{{3:{{121:{ValidUetr}}}}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var uetr).Should().BeTrue();
        uetr.Should().Be(ValidUetr);
    }

    [Fact]
    public void TryExtract_MissingField121_ReturnsFalse()
    {
        var mt = "{1:F01BANKBEBB3030000001}{3:{103:TGT}}{4:\r\n:20:REF001\r\n-}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_EmptyMessage_ReturnsFalse()
    {
        _sut.TryExtract([], MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_MalformedNoClosingBrace_ReturnsFalse()
    {
        var mt = $"{{3:{{121:{ValidUetr}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_Field121WrongUuidVersion_ReturnsFalse()
    {
        var mt = "{3:{121:e23a4928-879e-3e44-b049-59eb16361a49}}"; // version 3
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_Field121NotAUuid_ReturnsFalse()
    {
        var mt = "{3:{121:not-a-uuid-value}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_WrongFormat_ReturnsFalse()
    {
        var mt = $"{{3:{{121:{ValidUetr}}}}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_EmptyField121Value_ReturnsFalse()
    {
        var mt = "{3:{121:}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out _).Should().BeFalse();
    }
}
