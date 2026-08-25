using System.Text;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Xunit;

namespace Mediator.Tests.Extractors;

public sealed class RawTextCorrelationKeyExtractorTests
{
    private const string SampleKey = "e23a4928-879e-4e44-b049-59eb16361a49";
    private readonly RawTextCorrelationKeyExtractor _sut = new("BizMsgIdr");

    private static ReadOnlySpan<byte> Bytes(string s) => Encoding.UTF8.GetBytes(s);

    [Fact]
    public void TryExtract_PlainXmlElement_ReturnsKey()
    {
        const string xml = $"""
            <Root>
              <BizMsgIdr>{SampleKey}</BizMsgIdr>
            </Root>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_ElementInsideCdata_ReturnsKey()
    {
        var xml = $"""
            <Root>
              <ApplicationHeader><![CDATA[<AppHdr>
                <BizMsgIdr>{SampleKey}</BizMsgIdr>
              </AppHdr>]]></ApplicationHeader>
            </Root>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_NamespacePrefixedElement_ReturnsKey()
    {
        var xml = $"""
            <Root xmlns:head="urn:iso:std:iso:20022:tech:xsd:head.001.001.02">
              <head:BizMsgIdr>{SampleKey}</head:BizMsgIdr>
            </Root>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_NamespacePrefixedInsideCdata_ReturnsKey()
    {
        var xml = $"""
            <Root>
              <ApplicationHeader><![CDATA[<AppHdr xmlns:head="urn:iso:std:iso:20022:tech:xsd:head.001.001.02">
                <head:BizMsgIdr>{SampleKey}</head:BizMsgIdr>
              </AppHdr>]]></ApplicationHeader>
            </Root>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_AmpEnvelopeSample_ReturnsKeyFromCdata()
    {
        var amp = $"""
            <AMP version="6.1.0">
              <ProtocolParameters>
                <InterAct>
                  <Parameters>
                    <MsgRef>some-other-ref</MsgRef>
                    <ApplicationHeader><![CDATA[<AppHdr xmlns="urn:iso:std:iso:20022:tech:xsd:head.001.001.02">
              <BizMsgIdr>{SampleKey}</BizMsgIdr>
            </AppHdr>]]></ApplicationHeader>
                  </Parameters>
                </InterAct>
              </ProtocolParameters>
            </AMP>
            """;
        _sut.TryExtract(Bytes(amp), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_UppercaseValue_NormalizesToLower()
    {
        const string upper = "E23A4928-879E-4E44-B049-59EB16361A49";
        var xml = $"<Root><BizMsgIdr>{upper}</BizMsgIdr></Root>";
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_MissingElement_ReturnsFalse()
    {
        const string xml = "<Root><OtherElement>value</OtherElement></Root>";
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_EmptyElement_ReturnsFalse()
    {
        const string xml = "<Root><BizMsgIdr></BizMsgIdr></Root>";
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_WhitespaceOnlyValue_ReturnsFalse()
    {
        const string xml = "<Root><BizMsgIdr>   </BizMsgIdr></Root>";
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_MtFormatWithXmlBody_ReturnsKey()
    {
        // Format-agnostic: CGI Kafka responses are JSON-sniffed as Mt but contain literal XML tags.
        var xml = $"<Root><BizMsgIdr>{SampleKey}</BizMsgIdr></Root>";
        _sut.TryExtract(Bytes(xml), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_JsonWrappedXml_MtFormat_ReturnsKey()
    {
        // CGI outbound Kafka response: JSON body containing XML with the element literally in the bytes.
        var json = $$$"""
            {"msgAsSentId":12345,"fullMsgData":"<?xml version='1.0'?><Root><BizMsgIdr>{{{SampleKey}}}</BizMsgIdr></Root>"}
            """;
        _sut.TryExtract(Bytes(json), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_EmptyMessage_ReturnsFalse()
    {
        _sut.TryExtract([], MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_FirstOccurrenceWins()
    {
        const string xml = """
            <Root>
              <BizMsgIdr>first-ref</BizMsgIdr>
              <BizMsgIdr>second-ref</BizMsgIdr>
            </Root>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be("first-ref");
    }
}
