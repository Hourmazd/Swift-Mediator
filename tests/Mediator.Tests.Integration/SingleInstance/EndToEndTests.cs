using System.Text;
using FluentAssertions;
using Mediator.Core.Backplane;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Mediator.Infrastructure.Bus;
using Xunit;

namespace Mediator.Tests.Integration.SingleInstance;

/// <summary>
/// End-to-end integration tests that exercise the full single-instance request/reply
/// pipeline — inject → vendor simulation → capture → backplane → correlator — using
/// only in-process components. No external broker or Redis is required.
/// </summary>
/// <remarks>
/// The wiring mirrors exactly what the production host will configure in Step 4:
/// <list type="number">
///   <item><description>
///     <see cref="InProcessCompletionBackplane"/> subscriber routes each
///     <see cref="CompletionMessage"/> to <see cref="RequestReplyCorrelator.TryComplete"/>.
///   </description></item>
///   <item><description>
///     The capture consumer extracts the UETR from the MX reply and publishes a
///     <see cref="CompletionMessage"/> to the backplane.
///   </description></item>
///   <item><description>
///     <see cref="InMemoryMessageBus.RunVendorSimulationAsync"/> simulates the vendor
///     by transforming any injected message into a minimal MX reply.
///   </description></item>
/// </list>
/// </remarks>
public sealed class EndToEndTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

    // ── Chain setup ───────────────────────────────────────────────────────────

    /// <summary>
    /// Wires the full in-process pipeline and starts the vendor simulation and
    /// capture consumer as background tasks. Returns the components the test needs
    /// plus a <see cref="CancellationTokenSource"/> to shut everything down cleanly.
    /// </summary>
    private static async Task<(
        InMemoryMessageBus Bus,
        RequestReplyCorrelator Correlator,
        CancellationTokenSource Cts)> SetupChainAsync()
    {
        var cts = new CancellationTokenSource();
        var bus = new InMemoryMessageBus();
        var correlator = new RequestReplyCorrelator();
        var backplane = new InProcessCompletionBackplane();
        var mxExtractor = new MxUetrExtractor();

        // Backplane → correlator: each completion signal attempts to resolve a local TCS.
        await backplane.SubscribeAsync(msg =>
        {
            correlator.TryComplete(msg.Uetr,
                new CapturedReply(msg.Uetr, msg.Payload, msg.CapturedUtcTicks));
            return Task.CompletedTask;
        }, cts.Token);

        // Capture consumer → backplane: extract UETR from MX reply, broadcast completion.
        _ = bus.StartCaptureConsumerAsync(async (message, ct) =>
        {
            if (mxExtractor.TryExtract(message.Body.Span, message.Format, out var uetr))
                await backplane.PublishCompletionAsync(
                    new CompletionMessage(uetr, message.Body, DateTime.UtcNow.Ticks), ct);
        }, cts.Token);

        // Vendor simulation: transform any inject message into a minimal MX reply.
        _ = bus.RunVendorSimulationAsync(cts.Token);

        return (bus, correlator, cts);
    }

    // ── MT inject ─────────────────────────────────────────────────────────────

    [Fact]
    public async Task RoundTrip_MtInject_ReturnsMxReplyWithMatchingUetr()
    {
        var (bus, correlator, cts) = await SetupChainAsync();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        var mt = $"{{1:F01BANKBEBB3030000001}}{{3:{{121:{uetr}}}}}{{4:\r\n:20:REF001\r\n-}}";

        // Register before publish to ensure the TCS exists when the reply arrives.
        var replyTask = correlator.RegisterAsync(uetr, TestTimeout, cts.Token);
        await bus.PublishAsync(
            new BusMessage(Encoding.ASCII.GetBytes(mt), MessageFormat.Mt), cts.Token);

        var reply = await replyTask;

        reply.Uetr.Should().Be(uetr);
        reply.Payload.IsEmpty.Should().BeFalse();
        correlator.PendingCount.Should().Be(0);

        await cts.CancelAsync();
    }

    // ── MX inject (30 % traffic path) ────────────────────────────────────────

    [Fact]
    public async Task RoundTrip_MxInject_ReturnsMxReplyWithMatchingUetr()
    {
        var (bus, correlator, cts) = await SetupChainAsync();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";

        // Simulate the 30 % ISO 20022 inject traffic (e.g. sese.023 securities settlement).
        var mxInject = $"""
            <?xml version="1.0" encoding="UTF-8"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:sese.023.001.10">
              <SctiesSttlmTxInstr>
                <TxDtls>
                  <TxId>
                    <UETR>{uetr}</UETR>
                  </TxId>
                </TxDtls>
              </SctiesSttlmTxInstr>
            </Document>
            """;

        var replyTask = correlator.RegisterAsync(uetr, TestTimeout, cts.Token);
        await bus.PublishAsync(
            new BusMessage(Encoding.UTF8.GetBytes(mxInject), MessageFormat.Mx), cts.Token);

        var reply = await replyTask;

        reply.Uetr.Should().Be(uetr);
        correlator.PendingCount.Should().Be(0);

        await cts.CancelAsync();
    }

    // ── 10 k concurrent ───────────────────────────────────────────────────────

    [Fact]
    public async Task RoundTrip_TenThousandConcurrentMtMessages_AllCompleteNoDeadlock()
    {
        var (bus, correlator, cts) = await SetupChainAsync();
        const int count = 10_000;

        // UETRs of the form 00000000-0000-4000-8000-000000000000 are all valid UUID v4.
        var uetrs = Enumerable.Range(0, count)
            .Select(i => $"{i:x8}-0000-4000-8000-000000000000")
            .ToArray();

        var tasks = uetrs.Select(async u =>
        {
            var replyTask = correlator.RegisterAsync(u, TestTimeout, cts.Token);
            var mt = $"{{3:{{121:{u}}}}}";
            await bus.PublishAsync(
                new BusMessage(Encoding.ASCII.GetBytes(mt), MessageFormat.Mt), cts.Token);
            return await replyTask;
        }).ToArray();

        var results = await Task.WhenAll(tasks);

        results.Should().HaveCount(count);
        results.Should().AllSatisfy(r => r.Uetr.Should().NotBeNullOrEmpty());
        correlator.PendingCount.Should().Be(0);

        await cts.CancelAsync();
    }

    // ── Timeout (vendor never replies) ────────────────────────────────────────

    [Fact]
    public async Task RoundTrip_VendorNeverReplies_TimesOutAndLeavesNoDictLeak()
    {
        // Intentionally no vendor simulation running — no reply will ever arrive.
        using var cts = new CancellationTokenSource();
        var correlator = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";

        Func<Task> act = () =>
            correlator.RegisterAsync(uetr, TimeSpan.FromMilliseconds(50), cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        correlator.PendingCount.Should().Be(0);
    }
}
