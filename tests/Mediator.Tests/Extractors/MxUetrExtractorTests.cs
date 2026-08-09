using System.Text;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Xunit;

namespace Mediator.Tests.Extractors;

/// <summary>
/// Unit tests for <see cref="MxUetrExtractor"/>, covering namespace-qualified and
/// namespace-prefixed ISO 20022 documents, multiple message-type namespaces, case
/// normalisation, malformed XML, and wrong-format rejection.
/// </summary>
public sealed class MxUetrExtractorTests
{
    private const string ValidUetr = "e23a4928-879e-4e44-b049-59eb16361a49";
    private readonly MxUetrExtractor _sut = new();

    private static ReadOnlySpan<byte> Bytes(string s) => Encoding.UTF8.GetBytes(s);

    private static string Pacs008(string uetr, string ns = "urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08") => $"""
        <?xml version="1.0" encoding="UTF-8"?>
        <Document xmlns="{ns}">
          <FIToFICstmrCdtTrf>
            <CdtTrfTxInf>
              <PmtId>
                <EndToEndId>E2E001</EndToEndId>
                <UETR>{uetr}</UETR>
              </PmtId>
            </CdtTrfTxInf>
          </FIToFICstmrCdtTrf>
        </Document>
        """;

    [Fact]
    public void TryExtract_ValidPacs008_ReturnsTrue()
    {
        _sut.TryExtract(Bytes(Pacs008(ValidUetr)), MessageFormat.Mx, out var uetr).Should().BeTrue();
        uetr.Should().Be(ValidUetr);
    }

    [Fact]
    public void TryExtract_UppercaseUetrInXml_NormalizesToLower()
    {
        const string upper = "E23A4928-879E-4E44-B049-59EB16361A49";
        _sut.TryExtract(Bytes(Pacs008(upper)), MessageFormat.Mx, out var uetr).Should().BeTrue();
        uetr.Should().Be(ValidUetr);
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
                    <ns0:UETR>{ValidUetr}</ns0:UETR>
                  </ns0:PmtId>
                </ns0:CdtTrfTxInf>
              </ns0:FIToFICstmrCdtTrf>
            </ns0:Document>
            """;
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var uetr).Should().BeTrue();
        uetr.Should().Be(ValidUetr);
    }

    [Fact]
    public void TryExtract_DifferentIso20022Namespace_ReturnsTrue()
    {
        var xml = Pacs008(ValidUetr, "urn:iso:std:iso:20022:tech:xsd:pacs.009.001.08");
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out var uetr).Should().BeTrue();
        uetr.Should().Be(ValidUetr);
    }

    [Fact]
    public void TryExtract_MissingUetrElement_ReturnsFalse()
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
    public void TryExtract_WrongFormat_ReturnsFalse()
    {
        _sut.TryExtract(Bytes(Pacs008(ValidUetr)), MessageFormat.Mt, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_InvalidUetrValueInElement_ReturnsFalse()
    {
        var xml = Pacs008("not-a-valid-uuid");
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }

    [Fact]
    public void TryExtract_EmptyUetrElement_ReturnsFalse()
    {
        var xml = Pacs008(string.Empty);
        _sut.TryExtract(Bytes(xml), MessageFormat.Mx, out _).Should().BeFalse();
    }
}
