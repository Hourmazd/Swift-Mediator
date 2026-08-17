using System.Diagnostics.CodeAnalysis;
using System.Text;
using FluentAssertions;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Mediator.Core.Observability;
using Mediator.Infrastructure.Bus;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Xunit;

namespace Mediator.Tests.Integration.Bus;

[SuppressMessage("Design", "CA1001", Justification = "Disposal handled by IAsyncLifetime.DisposeAsync")]
public sealed class RabbitMqBusTests : IAsyncLifetime
{
    private const string ConnectionString = "amqp://guest:guest@localhost:5672";

    private readonly string _injectQueue = $"test.inject.{Guid.NewGuid():N}";
    private readonly string _captureQueue = $"test.capture.{Guid.NewGuid():N}";

    private RabbitMqMessageBus? _bus;
    private MediatorMetrics? _metrics;
    private bool _available;

    public async Task InitializeAsync()
    {
        _available = await IsAvailableAsync();
        if (!_available)
            return;

        _metrics = new MediatorMetrics(new RequestReplyCorrelator());
        _bus = new RabbitMqMessageBus(
            ConnectionString, _injectQueue, [_captureQueue],
            _metrics, NullLogger<RabbitMqMessageBus>.Instance);
        await _bus.InitializeAsync(CancellationToken.None);
    }

    public async Task DisposeAsync()
    {
        if (_bus is not null)
            await _bus.DisposeAsync();
        _metrics?.Dispose();
    }

    [Fact]
    public async Task PublishAsync_MessageArrivesOnInjectQueue()
    {
        if (!_available)
            return;

        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var mt = $"{{3:{{121:{uetr}}}}}{{4:\n-}}";

        var received = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);

        var factory = new ConnectionFactory { Uri = new Uri(ConnectionString) };
        await using var conn = await factory.CreateConnectionAsync(CancellationToken.None);
        var ch = await conn.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false));
        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += (_, ea) =>
        {
            received.TrySetResult(ea.Body.ToArray());
            return Task.CompletedTask;
        };
        await ch.BasicConsumeAsync(_injectQueue, autoAck: true, consumerTag: string.Empty,
            noLocal: false, exclusive: false, arguments: null, consumer: consumer);

        await _bus!.PublishAsync(new BusMessage(Encoding.UTF8.GetBytes(mt), MessageFormat.Mt));

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var body = await received.Task.WaitAsync(cts.Token);

        Encoding.UTF8.GetString(body).Should().Contain(uetr);
    }

    [Fact]
    public async Task StartCaptureConsumerAsync_HandlerInvokedForMessagesOnCaptureQueue()
    {
        if (!_available)
            return;

        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var mx = BuildMxReply(uetr);

        var received = new TaskCompletionSource<BusMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var consumeTask = _bus!.StartCaptureConsumerAsync((msg, _) =>
        {
            received.TrySetResult(msg);
            return Task.CompletedTask;
        }, cts.Token);

        var factory = new ConnectionFactory { Uri = new Uri(ConnectionString) };
        await using var conn = await factory.CreateConnectionAsync(CancellationToken.None);
        var ch = await conn.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false));
        await ch.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: _captureQueue,
            mandatory: false,
            basicProperties: new BasicProperties(),
            body: Encoding.UTF8.GetBytes(mx));

        var msg = await received.Task.WaitAsync(cts.Token);
        cts.Cancel();
        try { await consumeTask.WaitAsync(TimeSpan.FromSeconds(2)); }
        catch (OperationCanceledException) { }

        Encoding.UTF8.GetString(msg.Body.Span).Should().Contain(uetr);
    }

    private static async Task<bool> IsAvailableAsync()
    {
        try
        {
            var factory = new ConnectionFactory { Uri = new Uri(ConnectionString) };
            await using var conn = await factory.CreateConnectionAsync(CancellationToken.None);
            return true;
        }
        catch
        {
            return false;
        }
    }

    private static string BuildMxReply(string uetr) =>
        $"""
        <?xml version="1.0" encoding="UTF-8"?>
        <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
          <FIToFICstmrCdtTrf><CdtTrfTxInf><PmtId><UETR>{uetr}</UETR></PmtId></CdtTrfTxInf></FIToFICstmrCdtTrf>
        </Document>
        """;
}
