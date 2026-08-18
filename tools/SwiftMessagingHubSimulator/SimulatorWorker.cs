using System.Text;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace SwiftMessagingHubSimulator;

public sealed class SimulatorWorker : BackgroundService
{
    private readonly SimulatorOptions _options;
    private readonly SimulatorMetrics _metrics;
    private readonly ILogger<SimulatorWorker> _logger;
    private readonly MtCorrelationKeyExtractor _extractor = new("121");

    public SimulatorWorker(
        IOptions<SimulatorOptions> options,
        SimulatorMetrics metrics,
        ILogger<SimulatorWorker> logger)
    {
        _options = options.Value;
        _metrics = metrics;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            SimulatorLog.Connecting(_logger,
                _options.ConnectionString, _options.InjectQueue, _options.CaptureQueue);

            var factory = new ConnectionFactory
            {
                Uri = new Uri(_options.ConnectionString),
                AutomaticRecoveryEnabled = true,
            };

            await using var connection = await factory
                .CreateConnectionAsync("SwiftMessagingHubSimulator", stoppingToken)
                .ConfigureAwait(false);

            connection.ConnectionShutdownAsync += (_, _) =>
            {
                SimulatorLog.ConnectionLost(_logger);
                return Task.CompletedTask;
            };

            connection.RecoverySucceededAsync += (_, _) =>
            {
                _metrics.BusReconnects.Add(1);
                SimulatorLog.ConnectionRecovered(_logger);
                return Task.CompletedTask;
            };

            await DeclareQueuesAsync(connection, stoppingToken).ConfigureAwait(false);

            SimulatorLog.Started(_logger, _options.ConsumerCount,
                _options.InjectQueue, _options.CaptureQueue,
                _options.MinLatencyMs, _options.MaxLatencyMs);

            var tasks = new Task[_options.ConsumerCount];
            for (var i = 0; i < _options.ConsumerCount; i++)
                tasks[i] = RunConsumerAsync(connection, stoppingToken);

            await Task.WhenAll(tasks).ConfigureAwait(false);
            SimulatorLog.Stopped(_logger);
        }
        catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
        {
            SimulatorLog.FatalError(_logger, ex);
            throw;
        }
    }

    private async Task DeclareQueuesAsync(IConnection connection, CancellationToken ct)
    {
        var opts = new CreateChannelOptions(
            publisherConfirmationsEnabled: false,
            publisherConfirmationTrackingEnabled: false);

        await using var ch = await connection.CreateChannelAsync(opts, ct).ConfigureAwait(false);

        await ch.QueueDeclareAsync(
            _options.InjectQueue, durable: true, exclusive: false, autoDelete: false,
            arguments: null, noWait: false, passive: false, cancellationToken: ct)
            .ConfigureAwait(false);

        await ch.QueueDeclareAsync(
            _options.CaptureQueue, durable: true, exclusive: false, autoDelete: false,
            arguments: null, noWait: false, passive: false, cancellationToken: ct)
            .ConfigureAwait(false);
    }

    private async Task RunConsumerAsync(IConnection connection, CancellationToken stoppingToken)
    {
        var channelOpts = new CreateChannelOptions(
            publisherConfirmationsEnabled: false,
            publisherConfirmationTrackingEnabled: false);

        var consumeChannel = await connection.CreateChannelAsync(channelOpts, stoppingToken).ConfigureAwait(false);
        var publishChannel = await connection.CreateChannelAsync(channelOpts, stoppingToken).ConfigureAwait(false);

        try
        {
            await consumeChannel
                .BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, stoppingToken)
                .ConfigureAwait(false);

            var consumer = new AsyncEventingBasicConsumer(consumeChannel);
            consumer.ReceivedAsync += async (_, ea) =>
            {
                var body = ea.Body.ToArray();
                try
                {
                    if (!_extractor.TryExtract(body, MessageFormat.Mt, out var key))
                    {
                        _metrics.MessagesFailed.Add(1);
                        SimulatorLog.ExtractionFailed(_logger);
                        await consumeChannel
                            .BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, CancellationToken.None)
                            .ConfigureAwait(false);
                        return;
                    }

                    _metrics.MessagesReceived.Add(1);
                    SimulatorLog.Received(_logger, key);

                    var delayMs = Random.Shared.Next(_options.MinLatencyMs, _options.MaxLatencyMs + 1);
                    await Task.Delay(delayMs, stoppingToken).ConfigureAwait(false);

                    await publishChannel.BasicPublishAsync(
                        exchange: string.Empty,
                        routingKey: _options.CaptureQueue,
                        mandatory: false,
                        body: BuildMxReply(key),
                        cancellationToken: CancellationToken.None)
                        .ConfigureAwait(false);

                    await consumeChannel
                        .BasicAckAsync(ea.DeliveryTag, multiple: false, CancellationToken.None)
                        .ConfigureAwait(false);

                    _metrics.MessagesForwarded.Add(1);
                    _metrics.ProcessingLatencyMs.Record(delayMs);
                    SimulatorLog.Forwarded(_logger, key, delayMs);
                }
                catch (OperationCanceledException) { }
                catch (Exception ex)
                {
                    _metrics.MessagesFailed.Add(1);
                    SimulatorLog.ProcessingError(_logger, ex);
                    try
                    {
                        await consumeChannel
                            .BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true, CancellationToken.None)
                            .ConfigureAwait(false);
                    }
                    catch (Exception nackEx)
                    {
                        SimulatorLog.NackFailed(_logger, nackEx);
                    }
                }
            };

            await consumeChannel.BasicConsumeAsync(
                queue: _options.InjectQueue,
                autoAck: false,
                consumerTag: string.Empty,
                noLocal: false,
                exclusive: false,
                arguments: null,
                consumer: consumer,
                cancellationToken: stoppingToken)
                .ConfigureAwait(false);

            try { await Task.Delay(Timeout.Infinite, stoppingToken).ConfigureAwait(false); }
            catch (OperationCanceledException) { }
        }
        finally
        {
            await consumeChannel.DisposeAsync().ConfigureAwait(false);
            await publishChannel.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static ReadOnlyMemory<byte> BuildMxReply(string uetr)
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
        return Encoding.UTF8.GetBytes(xml);
    }
}
