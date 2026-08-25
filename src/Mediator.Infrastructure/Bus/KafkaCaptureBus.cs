using System.Threading.Channels;
using Confluent.Kafka;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Mediator.Core.Observability;
using Mediator.Infrastructure.Observability;
using Microsoft.Extensions.Logging;

namespace Mediator.Infrastructure.Bus;

public sealed partial class KafkaCaptureBus : ICaptureBus
{
    private readonly string _bootstrapServers;
    private readonly IReadOnlyList<string> _topics;
    private readonly string _consumerGroup;
    private readonly int _sessionTimeoutMs;
    private readonly int _maxPollIntervalMs;
    private readonly int _autoCommitIntervalMs;
    private readonly string _autoOffsetReset;
    private readonly int _channelCapacity;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<KafkaCaptureBus> _logger;
    private long _lastProgressTicks = Environment.TickCount64;
    private const long ReadinessThresholdMs = 10_000;
    private int _disposed;

    public IReadOnlyList<string> CaptureDestinations => _topics;

    // Ready as long as the poll loop has made progress within the threshold window.
    // A 2 s reconnect delay is invisible here; only a sustained outage (≥10 s) flips false.
    public bool IsReady =>
        Volatile.Read(ref _disposed) == 0 &&
        Environment.TickCount64 - Volatile.Read(ref _lastProgressTicks) < ReadinessThresholdMs;

    public KafkaCaptureBus(
        string bootstrapServers,
        IReadOnlyList<string> topics,
        string consumerGroup,
        int sessionTimeoutMs,
        int maxPollIntervalMs,
        int autoCommitIntervalMs,
        string autoOffsetReset,
        int channelCapacity,
        MediatorMetrics metrics,
        ILogger<KafkaCaptureBus> logger)
    {
        _bootstrapServers = bootstrapServers;
        _topics = topics;
        _consumerGroup = consumerGroup;
        _sessionTimeoutMs = sessionTimeoutMs;
        _maxPollIntervalMs = maxPollIntervalMs;
        _autoCommitIntervalMs = autoCommitIntervalMs;
        _autoOffsetReset = autoOffsetReset;
        _channelCapacity = channelCapacity;
        _metrics = metrics;
        _logger = logger;
    }

    public async Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default)
    {
        var relay = Channel.CreateBounded<ReadOnlyMemory<byte>>(
            new BoundedChannelOptions(_channelCapacity)
            {
                FullMode = BoundedChannelFullMode.DropWrite,
                SingleReader = true,
                SingleWriter = false,
                AllowSynchronousContinuations = false,
            });

        var processTask = ProcessRelayAsync(relay.Reader, handler, cancellationToken);

        var config = new ConsumerConfig
        {
            BootstrapServers = _bootstrapServers,
            GroupId = _consumerGroup,
            AutoOffsetReset = _autoOffsetReset == "earliest"
                ? AutoOffsetReset.Earliest
                : AutoOffsetReset.Latest,
            EnableAutoCommit = true,
            EnableAutoOffsetStore = false,
            AutoCommitIntervalMs = _autoCommitIntervalMs,
            SessionTimeoutMs = _sessionTimeoutMs,
            MaxPollIntervalMs = _maxPollIntervalMs,
        };

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    using var consumer = new ConsumerBuilder<Ignore, byte[]>(config)
                        .SetErrorHandler((_, e) => LogConsumerError(_logger, e.Reason, e.IsFatal))
                        .SetPartitionsAssignedHandler((_, partitions) =>
                        {
                            if (_logger.IsEnabled(LogLevel.Information))
                            {
                                var label = string.Join(',', partitions.Select(p => $"{p.Topic}[{p.Partition.Value}]"));
                                LogPartitionsAssigned(_logger, partitions.Count, label);
                            }
                        })
                        .SetPartitionsRevokedHandler((_, partitions) =>
                        {
                            if (_logger.IsEnabled(LogLevel.Warning))
                            {
                                var label = string.Join(',', partitions.Select(p => $"{p.Topic}[{p.Partition.Value}]"));
                                LogPartitionsRevoked(_logger, label);
                            }
                        })
                        .SetPartitionsLostHandler((_, partitions) =>
                        {
                            if (_logger.IsEnabled(LogLevel.Warning))
                            {
                                var label = string.Join(',', partitions.Select(p => $"{p.Topic}[{p.Partition.Value}]"));
                                LogPartitionsLost(_logger, label);
                            }
                        })
                        .SetOffsetsCommittedHandler((_, offsets) =>
                        {
                            if (offsets.Error.IsError)
                                LogOffsetCommitFailed(_logger, offsets.Error.Reason);
                            else if (_logger.IsEnabled(LogLevel.Debug))
                            {
                                var label = string.Join(',', offsets.Offsets.Select(o => $"{o.Topic}[{o.Partition}]@{o.Offset}"));
                                LogOffsetsCommitted(_logger, label);
                            }
                        })
                        .Build();

                    consumer.Subscribe(_topics);
                    var topicsLabel = string.Join(',', _topics);
                    LogConsumerStarted(_logger, topicsLabel, _consumerGroup);

                    while (!cancellationToken.IsCancellationRequested)
                    {
                        ConsumeResult<Ignore, byte[]>? result;
                        try
                        {
                            result = consumer.Consume(100);
                            Volatile.Write(ref _lastProgressTicks, Environment.TickCount64);
                        }
                        catch (ConsumeException ex) when (!cancellationToken.IsCancellationRequested)
                        {
                            LogConsumeException(_logger, ex);
                            continue;
                        }

                        if (result?.Message?.Value is null)
                            continue;

                        var body = new ReadOnlyMemory<byte>(result.Message.Value);
                        if (relay.Writer.TryWrite(body))
                        {
                            // StoreOffset can throw KafkaException if the partition was
                            // revoked mid-rebalance. Swallow it — the message is already
                            // enqueued; the offset just won't advance for this one message,
                            // which may cause a redelivery on restart (at-least-once).
                            try { consumer.StoreOffset(result); }
                            catch (KafkaException ex) { LogConsumeException(_logger, ex); }
                        }
                        else
                        {
                            _metrics.CapturesDropped.Add(1);
                        }
                    }
                }
                catch (OperationCanceledException) { return; }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                {
                    // Unexpected consumer error (e.g. broker disconnect surfaced as
                    // non-ConsumeException). Log, wait, then recreate the consumer.
                    LogConsumerUnexpectedExit(_logger, ex);
                    try
                    {
                        await Task.Delay(2_000, cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) { return; }
                }
            }
        }
        finally
        {
            relay.Writer.TryComplete();
            await processTask.ConfigureAwait(false);
        }
    }

    private static async Task ProcessRelayAsync(
        ChannelReader<ReadOnlyMemory<byte>> reader,
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken)
    {
        await foreach (var body in reader.ReadAllAsync(CancellationToken.None).ConfigureAwait(false))
        {
            await handler(new BusMessage(body, MessageFormatSniffer.Sniff(body.Span)), cancellationToken)
                .ConfigureAwait(false);
        }
    }

    public ValueTask DisposeAsync()
    {
        Interlocked.Exchange(ref _disposed, 1);
        return ValueTask.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Kafka consumer error: {Reason} (fatal={IsFatal})")]
    private static partial void LogConsumerError(ILogger logger, string reason, bool isFatal);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka consume exception")]
    private static partial void LogConsumeException(ILogger logger, Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka consumer exited unexpectedly; will reconnect")]
    private static partial void LogConsumerUnexpectedExit(ILogger logger, Exception ex);

    [LoggerMessage(Level = LogLevel.Information, Message = "Kafka capture consumer started on topic {Topic}, group {Group}")]
    private static partial void LogConsumerStarted(ILogger logger, string topic, string group);

    [LoggerMessage(Level = LogLevel.Information, Message = "Kafka partitions assigned (count={Count}): {Partitions}")]
    private static partial void LogPartitionsAssigned(ILogger logger, int count, string partitions);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka partitions revoked: {Partitions}")]
    private static partial void LogPartitionsRevoked(ILogger logger, string partitions);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka partitions lost: {Partitions}")]
    private static partial void LogPartitionsLost(ILogger logger, string partitions);

    [LoggerMessage(Level = LogLevel.Error, Message = "Kafka offset commit failed: {Reason}")]
    private static partial void LogOffsetCommitFailed(ILogger logger, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Kafka offsets committed: {Offsets}")]
    private static partial void LogOffsetsCommitted(ILogger logger, string offsets);
}
