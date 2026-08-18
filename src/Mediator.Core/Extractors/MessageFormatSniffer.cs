using Mediator.Core.Domain;

namespace Mediator.Core.Extractors;

public static class MessageFormatSniffer
{
    private static ReadOnlySpan<byte> Utf8Bom => [0xEF, 0xBB, 0xBF];

    public static MessageFormat Sniff(ReadOnlySpan<byte> message)
    {
        var span = message;

        if (span.StartsWith(Utf8Bom))
            span = span[3..];

        foreach (var b in span)
        {
            if (b is (byte)' ' or (byte)'\r' or (byte)'\n' or (byte)'\t')
                continue;
            return b == (byte)'<' ? MessageFormat.Mx : MessageFormat.Mt;
        }

        return MessageFormat.Mt;
    }
}
