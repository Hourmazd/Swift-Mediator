using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Threading.Channels;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;

namespace Mediator.Infrastructure.Bus;

/// <summary>
/// An in-process, vendor-simulating implementation of <see cref="IMessageBus"/> backed
/// by two bounded <see cref="Channel{T}"/> instances — one for inject messages and one
/// for captured replies.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Purpose:</strong> this bus is used exclusively in unit tests, integration
/// tests, and CI pipelines where no external broker (RabbitMQ, IBM MQ) is available.
/// It simulates the vendor product by reading injected MT/MX messages, extracting the
/// UETR, and emitting a minimal ISO 20022 MX reply to the capture channel.
/// </para>
/// <para>
/// <strong>Vendor simulation:</strong> call <see cref="RunVendorSimulationAsync"/> as
/// a background task before publishing messages. This method is <em>not</em> part of
/// <see cref="IMessageBus"/>; it is specific to this implementation and must be started
/// explicitly by test harnesses.
/// </para>
/// <para>
/// <strong>Channel capacity:</strong> both channels are bounded. If either fills up,
/// the writer awaits asynchronously — no thread is blocked and no messages are dropped.
/// </para>
/// </remarks>
public sealed class InMemoryMessageBus : IMessageBus
{
    private readonly Channel<BusMessage> _injectChannel;
    private readonly Channel<BusMessage> _captureChannel;
    private readonly MtUetrExtractor _mtExtractor = new();
    private readonly MxUetrExtractor _mxExtractor = new();

    /// <inheritdoc/>
    public string InjectDestination => "memory://inject";

    /// <inheritdoc/>
    public string CaptureDestination => "memory://capture";

    /// <summary>
    /// Initialises the bus with two bounded channels of the specified capacity.
    /// </summary>
    /// <param name="channelCapacity">
    /// Maximum number of messages each channel can buffer before writers wait.
    /// Defaults to 10,000 — sufficient for the 10 k concurrent integration test.
    /// </param>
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

    /// <summary>
    /// Writes <paramref name="message"/> to the inject channel asynchronously.
    /// The vendor simulation loop (<see cref="RunVendorSimulationAsync"/>) reads
    /// from this channel and produces a corresponding MX reply.
    /// </summary>
    /// <param name="message">The MT or MX message to inject.</param>
    /// <param name="cancellationToken">Propagates cancellation of the write.</param>
    public async ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default)
    {
        await _injectChannel.Writer.WriteAsync(message, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Starts a forward-only consumer loop on the capture channel, invoking
    /// <paramref name="handler"/> for each captured message. Completes when
    /// <paramref name="cancellationToken"/> is cancelled or the channel is closed.
    /// </summary>
    /// <param name="handler">
    /// Async callback invoked for each captured MX reply. Should extract the UETR
    /// and publish a completion signal via <see cref="ICompletionBackplane"/>.
    /// </param>
    /// <param name="cancellationToken">Signals the consumer to stop.</param>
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

    /// <summary>
    /// Runs the vendor simulation loop: reads every injected message, extracts its
    /// UETR (supporting both MT and MX inject formats), and writes a minimal
    /// ISO 20022 MX reply to the capture channel. Messages whose UETR cannot be
    /// extracted are silently dropped, mirroring real vendor behaviour on malformed input.
    /// </summary>
    /// <remarks>
    /// This method is intentionally <em>not</em> on <see cref="IMessageBus"/> — it is
    /// test infrastructure, not a production concern. Start it as a background
    /// <see cref="Task"/> using <c>_ = bus.RunVendorSimulationAsync(ct)</c> before
    /// publishing inject messages.
    /// </remarks>
    /// <param name="cancellationToken">Signals the simulation to stop.</param>
    public async Task RunVendorSimulationAsync(CancellationToken cancellationToken = default)
    {
        await foreach (var injected in _injectChannel.Reader
            .ReadAllAsync(cancellationToken).ConfigureAwait(false))
        {
            if (!TryExtractUetr(injected, out var uetr))
                continue;

            var reply = BuildMinimalMxReply(uetr);
            await _captureChannel.Writer.WriteAsync(reply, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Attempts to extract the UETR from <paramref name="message"/> using whichever
    /// extractor matches the message format (MT or MX).
    /// </summary>
    private bool TryExtractUetr(BusMessage message, [NotNullWhen(true)] out string? uetr)
    {
        var span = message.Body.Span;
        return _mtExtractor.TryExtract(span, message.Format, out uetr)
            || _mxExtractor.TryExtract(span, message.Format, out uetr);
    }

    /// <summary>
    /// Builds a minimal pacs.008-like ISO 20022 MX document containing only the
    /// <c>&lt;UETR&gt;</c> element. This is the smallest valid reply the
    /// <see cref="Core.Extractors.MxUetrExtractor"/> can consume to complete
    /// correlation — no other fields are required by the mediator.
    /// </summary>
    /// <param name="uetr">The UETR to embed in the reply document.</param>
    private static BusMessage BuildMinimalMxReply(string uetr)
    {
        var xml = $"""
            <?xml version="1.0" encoding="UTF-8"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <FIToFICstmrCdtTrf>
                <CdtTrfTxInf>
                  <PmtId>
                    <UETR>{uetr}</UETR>
                  </PmtId>
                </CdtTrfTxInf>
              </FIToFICstmrCdtTrf>
            </Document>
            """;
        return new BusMessage(Encoding.UTF8.GetBytes(xml), MessageFormat.Mx);
    }

    /// <summary>
    /// Signals both channel writers as complete so that any active readers drain
    /// and exit their <c>ReadAllAsync</c> loops cleanly.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        _injectChannel.Writer.TryComplete();
        _captureChannel.Writer.TryComplete();
        return ValueTask.CompletedTask;
    }
}
