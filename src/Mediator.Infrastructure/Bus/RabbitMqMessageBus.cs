using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Mediator.Core.Observability;
using Mediator.Infrastructure.Observability;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Threading.Channels;

namespace Mediator.Infrastructure.Bus;

public sealed class RabbitMqMessageBus : IMessageBus
{
    private readonly string _connectionString;
    private readonly string _mtInjectQueue;
    private readonly string _mxInjectQueue;
    private readonly IReadOnlyList<string> _captureQueues;
    private readonly int _injectPoolSize;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<RabbitMqMessageBus> _logger;

    private IConnection? _connection;
    private Channel<IChannel>? _publishPool;
    private volatile bool _isConnected;

    public IReadOnlyList<string> InjectDestinations =>
        _mtInjectQueue == _mxInjectQueue
            ? [_mtInjectQueue]
            : [_mtInjectQueue, _mxInjectQueue];

    public IReadOnlyList<string> CaptureDestinations => _captureQueues;
    public bool IsReady => _isConnected;

    public RabbitMqMessageBus(
        string connectionString,
        string mtInjectQueue,
        string mxInjectQueue,
        IReadOnlyList<string> captureQueues,
        int injectPoolSize,
        MediatorMetrics metrics,
        ILogger<RabbitMqMessageBus> logger)
    {
        _connectionString = connectionString;
        _mtInjectQueue = mtInjectQueue;
        _mxInjectQueue = mxInjectQueue;
        _captureQueues = captureQueues;
        _injectPoolSize = injectPoolSize;
        _metrics = metrics;
        _logger = logger;
    }

    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        var factory = new ConnectionFactory
        {
            Uri = new Uri(_connectionString),
            AutomaticRecoveryEnabled = true,
        };

        _connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);

        _connection.ConnectionShutdownAsync += (_, _) =>
        {
            _isConnected = false;
            InfrastructureLog.RabbitMqConnectionLost(_logger);
            return Task.CompletedTask;
        };

        _connection.RecoverySucceededAsync += (_, _) =>
        {
            _isConnected = true;
            _metrics.BusReconnects.Add(1);
            InfrastructureLog.RabbitMqConnectionRecovered(_logger);
            return Task.CompletedTask;
        };

        _isConnected = true;

        // Declare queues once on a dedicated channel, then close it.
        var declareChannel = await _connection.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: false,
                publisherConfirmationTrackingEnabled: false),
            cancellationToken).ConfigureAwait(false);

        await using (declareChannel)
        {
            await declareChannel.QueueDeclareAsync(
                _mtInjectQueue, durable: true, exclusive: false, autoDelete: false,
                arguments: null, noWait: false, passive: false,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            if (_mxInjectQueue != _mtInjectQueue)
                await declareChannel.QueueDeclareAsync(
                    _mxInjectQueue, durable: true, exclusive: false, autoDelete: false,
                    arguments: null, noWait: false, passive: false,
                    cancellationToken: cancellationToken).ConfigureAwait(false);

            foreach (var q in _captureQueues)
                await declareChannel.QueueDeclareAsync(
                    q, durable: true, exclusive: false, autoDelete: false,
                    arguments: null, noWait: false, passive: false,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        // Build the inject channel pool.
        _publishPool = Channel.CreateBounded<IChannel>(_injectPoolSize);
        for (var i = 0; i < _injectPoolSize; i++)
        {
            var ch = await _connection.CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: true,
                    publisherConfirmationTrackingEnabled: true),
                cancellationToken).ConfigureAwait(false);

            await _publishPool.Writer.WriteAsync(ch, cancellationToken).ConfigureAwait(false);
        }
    }

    public async ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default)
    {
        var ch = await _publishPool!.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var routingKey = message.Format == MessageFormat.Mt ? _mtInjectQueue : _mxInjectQueue;
            await ch.BasicPublishAsync(
                exchange: string.Empty,
                routingKey: routingKey,
                mandatory: false,
                basicProperties: new BasicProperties { DeliveryMode = DeliveryModes.Persistent },
                body: message.Body,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await _publishPool.Writer.WriteAsync(ch, CancellationToken.None).ConfigureAwait(false);
        }
    }

    public async Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default)
    {
        var channels = new IChannel[_captureQueues.Count];

        for (int i = 0; i < _captureQueues.Count; i++)
        {
            var ch = await _connection!.CreateChannelAsync(
                new CreateChannelOptions(
                    publisherConfirmationsEnabled: false,
                    publisherConfirmationTrackingEnabled: false),
                cancellationToken).ConfigureAwait(false);

            await ch.BasicQosAsync(
                prefetchSize: 0, prefetchCount: 100, global: false,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            var consumer = new AsyncEventingBasicConsumer(ch);
            consumer.ReceivedAsync += async (_, ea) =>
            {
                var body = ea.Body.ToArray();
                var msg = new BusMessage(body, MessageFormatSniffer.Sniff(body));
                try
                {
                    await handler(msg, cancellationToken).ConfigureAwait(false);
                    await ch.BasicAckAsync(ea.DeliveryTag, multiple: false, CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    await ch.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true, CancellationToken.None).ConfigureAwait(false);
                }
            };

            await ch.BasicConsumeAsync(
                _captureQueues[i], autoAck: false, consumerTag: string.Empty,
                noLocal: false, exclusive: false, arguments: null,
                consumer: consumer, cancellationToken: cancellationToken).ConfigureAwait(false);

            channels[i] = ch;
        }

        try
        {
            await Task.Delay(Timeout.Infinite, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
        finally
        {
            foreach (var ch in channels)
                await ch.DisposeAsync().ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        _isConnected = false;
        if (_publishPool is not null)
        {
            _publishPool.Writer.Complete();
            await foreach (var ch in _publishPool.Reader.ReadAllAsync())
                await ch.DisposeAsync().ConfigureAwait(false);
        }
        if (_connection is not null)
            await _connection.DisposeAsync().ConfigureAwait(false);
    }
}
