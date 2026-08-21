using System.Text;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Xunit;

namespace Mediator.Tests.Extractors;

public sealed class CompositeCorrelationKeyExtractorTests
{
    private static readonly MtCorrelationKeyExtractor Mt = new("121");
    private static readonly MxCorrelationKeyExtractor Mx = new("UETR");
    private readonly CompositeCorrelationKeyExtractor _sut = new([Mt, Mx]);

    private static ReadOnlySpan<byte> AsciiBytes(string s) => Encoding.ASCII.GetBytes(s);
    private static ReadOnlySpan<byte> Utf8Bytes(string s) => Encoding.UTF8.GetBytes(s);

    private const string SampleKey = "e23a4928-879e-4e44-b049-59eb16361a49";

    [Fact]
    public void TryExtract_MtMessage_DelegatesToMtExtractor()
    {
        var mt = $"{{3:{{121:{SampleKey}}}}}";
        _sut.TryExtract(AsciiBytes(mt), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_MxMessage_DelegatesToMxExtractor()
    {
        var xml = $"""
            <?xml version="1.0"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <FIToFICstmrCdtTrf><CdtTrfTxInf><PmtId><UETR>{SampleKey}</UETR></PmtId></CdtTrfTxInf></FIToFICstmrCdtTrf>
            </Document>
            """;
        _sut.TryExtract(Utf8Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_NoExtractorMatches_ReturnsFalse()
    {
        _sut.TryExtract(Utf8Bytes("<Document/>"), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_EmptyExtractorList_ReturnsFalse()
    {
        var empty = new CompositeCorrelationKeyExtractor([]);
        empty.TryExtract(AsciiBytes("{3:{121:abc}}"), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_AmpFin_MxFirstOrder_MxExtractorWinsOverEmbeddedMtPattern()
    {
        var sut = new CompositeCorrelationKeyExtractor([
            new MxCorrelationKeyExtractor("MsgUserReference"),
            new MtCorrelationKeyExtractor("108"),
        ]);
        const string ampFin = """
            <?xml version="1.0"?>
            <AMP>
              <ProtocolParameters>
                <FIN>
                  <UserHeaderBlock>
                    <MsgUserReference>amp-ref-001</MsgUserReference>
                  </UserHeaderBlock>
                  <Body>{3:{108:embedded-fin-ref}}</Body>
                </FIN>
              </ProtocolParameters>
            </AMP>
            """;
        sut.TryExtract(Utf8Bytes(ampFin), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be("amp-ref-001");
    }

    [Fact]
    public void TryExtract_PlainFin_MxFirstOrder_MtExtractorWins()
    {
        var sut = new CompositeCorrelationKeyExtractor([
            new MxCorrelationKeyExtractor("MsgUserReference"),
            new MtCorrelationKeyExtractor("108"),
        ]);
        const string fin = "{3:{108:plain-ref-001}}";
        sut.TryExtract(AsciiBytes(fin), MessageFormat.Mt, out var key).Should().BeTrue();
        key.Should().Be("plain-ref-001");
    }

    [Fact]
    public void TryExtract_MultipleCaptureMxNames_ResolvesCorrectElement()
    {
        var sut = new CompositeCorrelationKeyExtractor([
            new MxCorrelationKeyExtractor("MsgUserReference"),
            new MxCorrelationKeyExtractor("BizMsgIdr"),
        ]);

        const string ampFin = """
            <?xml version="1.0"?>
            <AMP><FIN><UserHeaderBlock><MsgUserReference>fin-ref</MsgUserReference></UserHeaderBlock></FIN></AMP>
            """;
        const string ampMx = """
            <?xml version="1.0"?>
            <AMP><AppHdr><BizMsgIdr>mx-ref</BizMsgIdr></AppHdr></AMP>
            """;

        sut.TryExtract(Utf8Bytes(ampFin), MessageFormat.Mx, out var key1).Should().BeTrue();
        key1.Should().Be("fin-ref");

        sut.TryExtract(Utf8Bytes(ampMx), MessageFormat.Mx, out var key2).Should().BeTrue();
        key2.Should().Be("mx-ref");
    }
}
