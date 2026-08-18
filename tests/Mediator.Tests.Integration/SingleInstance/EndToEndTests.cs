using System.Text;
using FluentAssertions;
using Mediator.Core.Backplane;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Mediator.Infrastructure.Bus;
using Xunit;

namespace Mediator.Tests.Integration.SingleInstance;

public sealed class EndToEndTests
{
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

    private static async Task<(
        InMemoryMessageBus Bus,
        RequestReplyCorrelator Correlator,
        CancellationTokenSource Cts)> SetupChainAsync()
    {
        var cts = new CancellationTokenSource();
        var bus = new InMemoryMessageBus();
        var correlator = new RequestReplyCorrelator();
        var backplane = new InProcessCompletionBackplane();
        var mxExtractor = new MxCorrelationKeyExtractor("UETR");

        await backplane.SubscribeAsync(msg =>
        {
            correlator.TryComplete(msg.CorrelationKey,
                new CapturedReply(msg.CorrelationKey, msg.Payload, msg.CapturedUtcTicks));
            return Task.CompletedTask;
        }, cts.Token);

        _ = bus.StartCaptureConsumerAsync(async (message, ct) =>
        {
            if (mxExtractor.TryExtract(message.Body.Span, message.Format, out var key))
                await backplane.PublishCompletionAsync(
                    new CompletionMessage(key, message.Body, DateTime.UtcNow.Ticks), ct);
        }, cts.Token);

        _ = bus.RunVendorSimulationAsync(cts.Token);

        return (bus, correlator, cts);
    }

    [Fact]
    public async Task RoundTrip_MtInject_ReturnsMxReplyWithMatchingKey()
    {
        var (bus, correlator, cts) = await SetupChainAsync();
        const string key = "e23a4928-879e-4e44-b049-59eb16361a49";
        var mt = $"{{1:F01BANKBEBB3030000001}}{{3:{{121:{key}}}}}{{4:\r\n:20:REF001\r\n-}}";

        var replyTask = correlator.RegisterAsync(key, TestTimeout, cts.Token);
        await bus.PublishAsync(
            new BusMessage(Encoding.ASCII.GetBytes(mt), MessageFormat.Mt), cts.Token);

        var reply = await replyTask;

        reply.CorrelationKey.Should().Be(key);
        reply.Payload.IsEmpty.Should().BeFalse();
        correlator.PendingCount.Should().Be(0);

        await cts.CancelAsync();
    }

    [Fact]
    public async Task RoundTrip_MxInject_ReturnsMxReplyWithMatchingKey()
    {
        var (bus, correlator, cts) = await SetupChainAsync();
        const string key = "e23a4928-879e-4e44-b049-59eb16361a49";

        var mxInject = $"""
            <?xml version="1.0" encoding="UTF-8"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:sese.023.001.10">
              <SctiesSttlmTxInstr>
                <TxDtls>
                  <TxId>
                    <UETR>{key}</UETR>
                  </TxId>
                </TxDtls>
              </SctiesSttlmTxInstr>
            </Document>
            """;

        var replyTask = correlator.RegisterAsync(key, TestTimeout, cts.Token);
        await bus.PublishAsync(
            new BusMessage(Encoding.UTF8.GetBytes(mxInject), MessageFormat.Mx), cts.Token);

        var reply = await replyTask;

        reply.CorrelationKey.Should().Be(key);
        correlator.PendingCount.Should().Be(0);

        await cts.CancelAsync();
    }

    [Fact]
    public async Task RoundTrip_TenThousandConcurrentMtMessages_AllCompleteNoDeadlock()
    {
        var (bus, correlator, cts) = await SetupChainAsync();
        const int count = 10_000;

        var keys = Enumerable.Range(0, count)
            .Select(i => $"{i:x8}-0000-4000-8000-000000000000")
            .ToArray();

        var tasks = keys.Select(async k =>
        {
            var replyTask = correlator.RegisterAsync(k, TestTimeout, cts.Token);
            var mt = $"{{3:{{121:{k}}}}}";
            await bus.PublishAsync(
                new BusMessage(Encoding.ASCII.GetBytes(mt), MessageFormat.Mt), cts.Token);
            return await replyTask;
        }).ToArray();

        var results = await Task.WhenAll(tasks);

        results.Should().HaveCount(count);
        results.Should().AllSatisfy(r => r.CorrelationKey.Should().NotBeNullOrEmpty());
        correlator.PendingCount.Should().Be(0);

        await cts.CancelAsync();
    }

    [Fact]
    public async Task RoundTrip_VendorNeverReplies_TimesOutAndLeavesNoDictLeak()
    {
        using var cts = new CancellationTokenSource();
        var correlator = new RequestReplyCorrelator();
        const string key = "e23a4928-879e-4e44-b049-59eb16361a49";

        Func<Task> act = () =>
            correlator.RegisterAsync(key, TimeSpan.FromMilliseconds(50), cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        correlator.PendingCount.Should().Be(0);
    }
}
