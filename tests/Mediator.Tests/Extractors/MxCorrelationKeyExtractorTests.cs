using System.Text;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Xunit;

namespace Mediator.Tests.Extractors;

public sealed class MxCorrelationKeyExtractorTests
{
    private const string SampleKey = "e23a4928-879e-4e44-b049-59eb16361a49";
    private readonly MxCorrelationKeyExtractor _sut = new("UETR");

    private static ReadOnlySpan<byte> Bytes(string s) => Encoding.UTF8.GetBytes(s);

    private static string Pacs008(string key, string elementName = "UETR", string ns = "urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08") => $"""
        <?xml version="1.0" encoding="UTF-8"?>
        <Document xmlns="{ns}">
          <FIToFICstmrCdtTrf>
            <CdtTrfTxInf>
              <PmtId>
                <EndToEndId>E2E001</EndToEndId>
                <{elementName}>{key}</{elementName}>
              </PmtId>
            </CdtTrfTxInf>
          </FIToFICstmrCdtTrf>
        </Document>
        """;

    [Fact]
    public void TryExtract_ValidPacs008_ReturnsTrue()
    {
        _sut.TryExtract(Bytes(Pacs008(SampleKey)), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_UppercaseValue_NormalizesToLower()
    {
        const string upper = "E23A4928-879E-4E44-B049-59EB16361A49";
        _sut.TryExtract(Bytes(Pacs008(upper)), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_ArbitraryStringValue_ReturnsTrue()
    {
        var xml = Pacs008("some-arbitrary-ref-123");
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be("some-arbitrary-ref-123");
    }

    [Fact]
    public void TryExtract_WithNamespacePrefix_ReturnsTrue()
    {
        const string xml = $"""
            <?xml version="1.0" encoding="UTF-8"?>
            <ns0:Document xmlns:ns0="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <ns0:FIToFICstmrCdtTrf>
                <ns0:CdtTrfTxInf>
                  <ns0:PmtId>
                    <ns0:UETR>{SampleKey}</ns0:UETR>
                  </ns0:PmtId>
                </ns0:CdtTrfTxInf>
              </ns0:FIToFICstmrCdtTrf>
            </ns0:Document>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_DifferentIso20022Namespace_ReturnsTrue()
    {
        var xml = Pacs008(SampleKey, ns: "urn:iso:std:iso:20022:tech:xsd:pacs.009.001.08");
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be(SampleKey);
    }

    [Fact]
    public void TryExtract_CustomElementName_ExtractsFromCorrectElement()
    {
        var sut = new MxCorrelationKeyExtractor("EndToEndId");
        var xml = Pacs008("E2E001", elementName: "EndToEndId");
        sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be("e2e001");
    }

    [Fact]
    public void TryExtract_CustomElementName_DoesNotMatchDifferentElement()
    {
        var sut = new MxCorrelationKeyExtractor("MsgId");
        var xml = Pacs008(SampleKey);
        sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_MissingElement_ReturnsFalse()
    {
        const string xml = """
            <?xml version="1.0" encoding="UTF-8"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <FIToFICstmrCdtTrf>
                <CdtTrfTxInf>
                  <PmtId>
                    <EndToEndId>E2E001</EndToEndId>
                  </PmtId>
                </CdtTrfTxInf>
              </FIToFICstmrCdtTrf>
            </Document>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_InvalidXml_ReturnsFalse()
    {
        _sut.TryExtract(Bytes("this is not xml <<< >>>"), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_EmptyMessage_ReturnsFalse()
    {
        _sut.TryExtract([], MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_PlainFin_ReturnsFalse()
    {
        const string fin = "{1:F01BANKBEBB3030000001}{3:{121:some-uuid}}{4:\r\n-}";
        _sut.TryExtract(Bytes(fin), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_EmptyElement_ReturnsFalse()
    {
        var xml = Pacs008(string.Empty);
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_SelfClosingTargetElement_ReturnsFalse()
    {
        const string xml = """
            <?xml version="1.0"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <FIToFICstmrCdtTrf><CdtTrfTxInf><PmtId><UETR/></PmtId></CdtTrfTxInf></FIToFICstmrCdtTrf>
            </Document>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_WhitespaceOnlyElement_ReturnsFalse()
    {
        const string xml = """
            <?xml version="1.0"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <FIToFICstmrCdtTrf><CdtTrfTxInf><PmtId><UETR>   </UETR></PmtId></CdtTrfTxInf></FIToFICstmrCdtTrf>
            </Document>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_ElementInsideRltd_ReturnsFalse()
    {
        var sut = new MxCorrelationKeyExtractor("BizMsgIdr");
        const string xml = """
            <?xml version="1.0"?>
            <AppHdr>
              <Rltd>
                <AppHdr>
                  <BizMsgIdr>original-ref</BizMsgIdr>
                </AppHdr>
              </Rltd>
            </AppHdr>
            """;
        sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_PrimaryBeforeRltd_ReturnsPrimary()
    {
        var sut = new MxCorrelationKeyExtractor("BizMsgIdr");
        const string xml = """
            <?xml version="1.0"?>
            <AppHdr>
              <BizMsgIdr>real-ref</BizMsgIdr>
              <Rltd>
                <AppHdr><BizMsgIdr>original-ref</BizMsgIdr></AppHdr>
              </Rltd>
            </AppHdr>
            """;
        sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be("real-ref");
    }

    [Fact]
    public void TryExtract_RltdBeforePrimary_ReturnsPrimary()
    {
        var sut = new MxCorrelationKeyExtractor("BizMsgIdr");
        const string xml = """
            <?xml version="1.0"?>
            <AppHdr>
              <Rltd>
                <AppHdr><BizMsgIdr>original-ref</BizMsgIdr></AppHdr>
              </Rltd>
              <BizMsgIdr>real-ref</BizMsgIdr>
            </AppHdr>
            """;
        sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be("real-ref");
    }

    [Fact]
    public void TryExtract_CustomAncestorExclusion_ExcludesCorrectly()
    {
        var sut = new MxCorrelationKeyExtractor("MsgUserReference",
            ancestorExclusions: ["OrgnlGrpInf"]);
        const string xml = """
            <?xml version="1.0"?>
            <Root>
              <OrgnlGrpInf><MsgUserReference>old-ref</MsgUserReference></OrgnlGrpInf>
              <MsgUserReference>real-ref</MsgUserReference>
            </Root>
            """;
        sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var key).Should().BeTrue();
        key.Should().Be("real-ref");
    }
}
