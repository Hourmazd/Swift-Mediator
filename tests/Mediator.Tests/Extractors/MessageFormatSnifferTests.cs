using System.Text;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Xunit;

namespace Mediator.Tests.Extractors;

public sealed class MessageFormatSnifferTests
{
    [Theory]
    [InlineData("{1:F01BANK}{4:\n-}")]
    [InlineData("{3:{121:abc}}{4:\n-}")]
    [InlineData("  {1:F01BANK}{4:\n-}")]
    public void Sniff_MtPayload_ReturnsMt(string payload)
    {
        var result = MessageFormatSniffer.Sniff(Encoding.UTF8.GetBytes(payload));
        result.Should().Be(MessageFormat.Mt);
    }

    [Theory]
    [InlineData("<?xml version=\"1.0\"?><Document/>")]
    [InlineData("<Document xmlns=\"urn:iso\"/>")]
    [InlineData("  <Document/>")]
    [InlineData("\r\n<Document/>")]
    public void Sniff_MxPayload_ReturnsMx(string payload)
    {
        var result = MessageFormatSniffer.Sniff(Encoding.UTF8.GetBytes(payload));
        result.Should().Be(MessageFormat.Mx);
    }

    [Fact]
    public void Sniff_MxWithUtf8Bom_ReturnsMx()
    {
        var bom = new byte[] { 0xEF, 0xBB, 0xBF };
        var xml = Encoding.UTF8.GetBytes("<?xml version=\"1.0\"?><Document/>");
        var result = MessageFormatSniffer.Sniff([.. bom, .. xml]);
        result.Should().Be(MessageFormat.Mx);
    }

    [Fact]
    public void Sniff_EmptySpan_ReturnsMt()
    {
        var result = MessageFormatSniffer.Sniff([]);
        result.Should().Be(MessageFormat.Mt);
    }

    [Fact]
    public void Sniff_WhitespaceOnly_ReturnsMt()
    {
        var result = MessageFormatSniffer.Sniff(Encoding.UTF8.GetBytes("   \r\n  "));
        result.Should().Be(MessageFormat.Mt);
    }
}
