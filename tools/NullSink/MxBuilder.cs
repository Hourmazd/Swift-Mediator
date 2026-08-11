using System.Text;

namespace NullSink;

/// <summary>
/// Builds the MX reply. The only thing that has to survive is the UETR - that is what the
/// mediator correlates on, since the product under test emits an entirely new message and
/// preserves no broker-level correlation.
/// </summary>
internal static class MxBuilder
{
    private const string Prefix =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
          <FIToFICstmrCdtTrf>
            <CdtTrfTxInf>
              <PmtId>
                <UETR>
        """;

    private const string Suffix =
        """
        </UETR>
              </PmtId>
            </CdtTrfTxInf>
          </FIToFICstmrCdtTrf>
        </Document>
        """;

    /// <param name="uetr">Correlation key, taken unchanged from the inbound MT.</param>
    /// <param name="payloadBytes">
    /// Pad the document to roughly this size. Reply size affects throughput, so calibration runs
    /// should use something close to the real message mix - 750, 1500 and 10000 bytes are the
    /// tiers in the requirements - rather than the smallest document that parses.
    /// </param>
    public static ReadOnlyMemory<byte> Build(string uetr, int payloadBytes)
    {
        var document = Prefix + uetr + Suffix;

        if (payloadBytes > 0)
        {
            // A comment in the epilogue: valid XML, cannot be mistaken for data, and cannot
            // collide with the UETR lookup, which stops at the first element of that local name
            // and therefore never reads this far.
            const int commentOverhead = 8; // newline + <!-- + -->
            int deficit = payloadBytes - Encoding.UTF8.GetByteCount(document) - commentOverhead;
            if (deficit > 0)
            {
                document = string.Concat(document, "\n<!--", new string('x', deficit), "-->");
            }
        }

        return Encoding.UTF8.GetBytes(document);
    }
}
