using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Threading.Channels;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;

namespace Mediator.Infrastructure.Bus;

public sealed class InMemoryMessageBus : IMessageBus
{
    private readonly Channel<BusMessage> _injectChannel;
    private readonly Channel<BusMessage> _captureChannel;
    private readonly MtCorrelationKeyExtractor _mtExtractor = new("121");
    private readonly MxCorrelationKeyExtractor _mxExtractor = new("UETR");

    public IReadOnlyList<string> InjectDestinations => ["memory://inject"];

    public IReadOnlyList<string> CaptureDestinations => ["memory://capture"];

    public bool IsReady => true;

    public InMemoryMessageBus(int channelCapacity = 10_000)
    {
        var options = new BoundedChannelOptions(channelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
        };
        _injectChannel = Channel.CreateBounded<BusMessage>(options);
        _captureChannel = Channel.CreateBounded<BusMessage>(options);
    }

    public async ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default)
    {
        await _injectChannel.Writer.WriteAsync(message, cancellationToken).ConfigureAwait(false);
    }

    public async Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default)
    {
        await foreach (var message in _captureChannel.Reader
            .ReadAllAsync(cancellationToken).ConfigureAwait(false))
        {
            await handler(message, cancellationToken).ConfigureAwait(false);
        }
    }

    public async Task RunVendorSimulationAsync(CancellationToken cancellationToken = default)
    {
        await foreach (var injected in _injectChannel.Reader
            .ReadAllAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!TryExtractUetr(injected, out var key))
                continue;

            var reply = BuildMinimalMxReply(key);
            await _captureChannel.Writer.WriteAsync(reply, cancellationToken).ConfigureAwait(false);
        }
    }

    private bool TryExtractUetr(BusMessage message, [NotNullWhen(true)] out string? key)
    {
        var span = message.Body.Span;
        return _mtExtractor.TryExtract(span, message.Format, out key)
            || _mxExtractor.TryExtract(span, message.Format, out key);
    }

    private static BusMessage BuildMinimalMxReply(string key)
    {
        var xml = $"""
            <?xml version="1.0" encoding="UTF-8"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <FIToFICstmrCdtTrf>
                <CdtTrfTxInf>
                  <PmtId>
                    <UETR>{key}</UETR>
                  </PmtId>
                </CdtTrfTxInf>
              </FIToFICstmrCdtTrf>
            </Document>
            """;
        return new BusMessage(Encoding.UTF8.GetBytes(xml), MessageFormat.Mx);
    }

    public ValueTask DisposeAsync()
    {
        _injectChannel.Writer.TryComplete();
        _captureChannel.Writer.TryComplete();
        return ValueTask.CompletedTask;
    }
}
