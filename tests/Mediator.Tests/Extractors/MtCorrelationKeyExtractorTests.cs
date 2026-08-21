using System.Text;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Xunit;

namespace Mediator.Tests.Extractors;

public sealed class MtCorrelationKeyExtractorTests
{
    private const string SampleKey = "e23a4928-879e-4e44-b049-59eb16361a49";
    private readonly MtCorrelationKeyExtractor _sut = new("121");

    private static ReadOnlySpan<byte> Bytes(string s) => Encoding.ASCII.GetBytes(s);

    [Fact]
    public void TryExtract_FullMtWithField121_ReturnsTrue()
    {
        var mt = $"{{1:F01BANKBEBB3030000001}}{{2:I103BANKDEFF3030N}}{{3:{{121:{SampleKey}}}}}{{4:\r\n:20:REF001\r\n-}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_Block3WithMultipleTags_ReturnsTrue()
    {
        var mt = $"{{1:F01BANKBEBB3030000001}}{{3:{{103:TGT}}{{121:{SampleKey}}}}}{{4:\r\n-}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_UppercaseValue_NormalizesToLowercase()
    {
        const string upper = "E23A4928-879E-4E44-B049-59EB16361A49";
        var mt = $"{{3:{{121:{upper}}}}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_MinimalField_ReturnsTrue()
    {
        var mt = $"{{3:{{121:{SampleKey}}}}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_ArbitraryStringValue_ReturnsTrue()
    {
        var mt = "{3:{121:not-a-uuid-just-a-string}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be("not-a-uuid-just-a-string");
    }

    [Fact]
    public void TryExtract_CustomFieldTag_ExtractsFromCorrectTag()
    {
        var sut = new MtCorrelationKeyExtractor("108");
        var mt = "{3:{108:MYREF-ABC-001}{121:some-other-value}}";
        sut.TryExtract(Bytes(mt), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be("myref-abc-001");
    }

    [Fact]
    public void TryExtract_CustomFieldTag_DoesNotMatchDifferentTag()
    {
        var sut = new MtCorrelationKeyExtractor("108");
        var mt = $"{{3:{{121:{SampleKey}}}}}";
        sut.TryExtract(Bytes(mt), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_MissingField_ReturnsFalse()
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
        var mt = $"{{3:{{121:{SampleKey}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_EmptyFieldValue_ReturnsFalse()
    {
        var mt = "{3:{121:}}";
        _sut.TryExtract(Bytes(mt), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_XmlBodyWithNoTagPattern_ReturnsFalse()
    {
        const string xml = "<Document><PmtId><UETR>some-uuid</UETR></PmtId></Document>";
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }
}
