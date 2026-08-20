using Confluent.Kafka;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Observability;
using Mediator.Infrastructure.Observability;
using Microsoft.Extensions.Logging;

namespace Mediator.Infrastructure.Bus;

public sealed partial class KafkaInjectBus : IInjectBus
{
    private readonly IProducer<Null, byte[]> _producer;
    private readonly string _topic;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<KafkaInjectBus> _logger;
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

        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers,
            Acks = acks switch
            {
                "all" or "-1" => Acks.All,
                "1"           => Acks.Leader,
                "0"           => Acks.None,
                _             => Acks.All,
            },
            // Idempotence prevents duplicates on retry; requires Acks.All.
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

        _producer = new ProducerBuilder<Null, byte[]>(config)
            .SetErrorHandler((_, e) =>
            {
                if (e.IsFatal)
                {
                    _isReady = false;
                    LogProducerFatalError(_logger, e.Reason);
                }
                else
                {
                    LogProducerError(_logger, e.Reason);
                }
            })
            .Build();

        _isReady = true;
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
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return ValueTask.CompletedTask;

        _isReady = false;
        // Flush outstanding messages before disposal (up to 5 s).
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
        return ValueTask.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Critical, Message = "Kafka producer fatal error: {Reason}")]
    private static partial void LogProducerFatalError(ILogger logger, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka producer error: {Reason}")]
    private static partial void LogProducerError(ILogger logger, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka message not persisted on topic {Topic} ({Bytes} bytes)")]
    private static partial void LogMessageNotPersisted(ILogger logger, string topic, int bytes);
}
