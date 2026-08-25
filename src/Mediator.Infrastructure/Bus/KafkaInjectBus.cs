using Confluent.Kafka;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Observability;
using Mediator.Infrastructure.Observability;
using Microsoft.Extensions.Logging;

namespace Mediator.Infrastructure.Bus;

public sealed partial class KafkaInjectBus : IInjectBus
{
    private readonly ProducerConfig _config;
    private readonly string _topic;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<KafkaInjectBus> _logger;
    private readonly CancellationTokenSource _cts = new();
    private volatile IProducer<Null, byte[]> _producer;
    private volatile bool _isReady;
    private int _disposed;

    public IReadOnlyList<string> InjectDestinations => [_topic];
    public bool IsReady => _isReady;

    public KafkaInjectBus(
        string bootstrapServers,
        string topic,
        string acks,
        int lingerMs,
        int batchSize,
        string compressionType,
        MediatorMetrics metrics,
        ILogger<KafkaInjectBus> logger)
    {
        _topic = topic;
        _metrics = metrics;
        _logger = logger;

        _config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = acks switch
            {
                "all" or "-1" => Acks.All,
                "1"           => Acks.Leader,
                "0"           => Acks.None,
                _             => Acks.All,
            },
            EnableIdempotence = true,
            LingerMs = lingerMs,
            BatchSize = batchSize,
            CompressionType = compressionType switch
            {
                "snappy" => CompressionType.Snappy,
                "gzip"   => CompressionType.Gzip,
                "lz4"    => CompressionType.Lz4,
                "zstd"   => CompressionType.Zstd,
                _        => CompressionType.None,
            },
        };

        _producer = BuildProducer();
        _isReady = true;
    }

    private IProducer<Null, byte[]> BuildProducer() =>
        new ProducerBuilder<Null, byte[]>(_config)
            .SetErrorHandler((prod, e) =>
            {
                if (e.IsFatal)
                {
                    _isReady = false;
                    LogProducerFatalError(_logger, e.Reason);
                    _ = Task.Run(RecoverProducerAsync);
                }
                else
                {
                    LogProducerError(_logger, e.Reason);
                }
            })
            .Build();

    private async Task RecoverProducerAsync()
    {
        while (!_cts.Token.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(2_000, _cts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { return; }

            if (Volatile.Read(ref _disposed) != 0) return;

            try
            {
                var newProducer = BuildProducer();

                if (Volatile.Read(ref _disposed) != 0)
                {
                    try { newProducer.Flush(TimeSpan.FromSeconds(1)); } catch { }
                    newProducer.Dispose();
                    return;
                }

                var old = Interlocked.Exchange(ref _producer, newProducer);
                _isReady = true;
                LogProducerRecovered(_logger);
                try { old.Flush(TimeSpan.FromSeconds(2)); } catch { }
                old.Dispose();
                return;
            }
            catch (Exception ex)
            {
                LogProducerError(_logger, ex.Message);
            }
        }
    }

    public async ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default)
    {
        // IProducer is thread-safe — no semaphore needed.
        var dr = await _producer.ProduceAsync(
            _topic,
            new Message<Null, byte[]> { Value = message.Body.ToArray() },
            cancellationToken).ConfigureAwait(false);

        if (dr.Status == PersistenceStatus.NotPersisted)
            LogMessageNotPersisted(_logger, _topic, dr.Message.Value.Length);
        else if (_logger.IsEnabled(LogLevel.Debug))
            LogMessagePublished(_logger, _topic, dr.Message.Value.Length, dr.Offset.Value);
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return ValueTask.CompletedTask;

        _isReady = false;
        _cts.Cancel();
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
        _cts.Dispose();
        return ValueTask.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Critical, Message = "Kafka producer fatal error: {Reason}")]
    private static partial void LogProducerFatalError(ILogger logger, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "Kafka producer recovered after fatal error")]
    private static partial void LogProducerRecovered(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka producer error: {Reason}")]
    private static partial void LogProducerError(ILogger logger, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Kafka message published to {Topic} ({Bytes} bytes) at offset {Offset}")]
    private static partial void LogMessagePublished(ILogger logger, string topic, int bytes, long offset);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka message not persisted on topic {Topic} ({Bytes} bytes)")]
    private static partial void LogMessageNotPersisted(ILogger logger, string topic, int bytes);
}
