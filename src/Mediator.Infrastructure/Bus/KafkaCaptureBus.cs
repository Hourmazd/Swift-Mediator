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
    private readonly int _channelCapacity;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<KafkaCaptureBus> _logger;
    private volatile bool _isReady;
    private int _disposed;

    public IReadOnlyList<string> CaptureDestinations => _topics;
    public bool IsReady => _isReady;

    public KafkaCaptureBus(
        string bootstrapServers,
        IReadOnlyList<string> topics,
        string consumerGroup,
        int sessionTimeoutMs,
        int maxPollIntervalMs,
        int autoCommitIntervalMs,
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
        _channelCapacity = channelCapacity;
        _metrics = metrics;
        _logger = logger;
    }

    public async Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default)
    {
        // Bounded channel decouples the poll loop from the handler, matching the IBM MQ pattern.
        // DropWrite keeps the poll loop unblocked; CapturesDropped metric tracks any loss.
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
            AutoOffsetReset = AutoOffsetReset.Latest,
            EnableAutoCommit = false,
            // Offsets are stored manually after a successful relay write and committed
            // periodically by the client at AutoCommitIntervalMs.
            EnableAutoOffsetStore = false,
            AutoCommitIntervalMs = _autoCommitIntervalMs,
            SessionTimeoutMs = _sessionTimeoutMs,
            MaxPollIntervalMs = _maxPollIntervalMs,
        };

        using var consumer = new ConsumerBuilder<Ignore, byte[]>(config)
            .SetErrorHandler((_, e) => LogConsumerError(_logger, e.Reason, e.IsFatal))
            .Build();

        consumer.Subscribe(_topics);
        _isReady = true;
        var topicsLabel = string.Join(',', _topics);
        LogConsumerStarted(_logger, topicsLabel, _consumerGroup);

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                ConsumeResult<Ignore, byte[]>? result;
                try
                {
                    // 100 ms poll timeout keeps the loop responsive to cancellation.
                    result = consumer.Consume(100);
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
                    consumer.StoreOffset(result);
                else
                    _metrics.CapturesDropped.Add(1);
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            _isReady = false;
            relay.Writer.TryComplete();
            try { consumer.Close(); } catch { }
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
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return ValueTask.CompletedTask;

        _isReady = false;
        return ValueTask.CompletedTask;
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "Kafka consumer error: {Reason} (fatal={IsFatal})")]
    private static partial void LogConsumerError(ILogger logger, string reason, bool isFatal);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Kafka consume exception")]
    private static partial void LogConsumeException(ILogger logger, Exception ex);

    [LoggerMessage(Level = LogLevel.Information, Message = "Kafka capture consumer started on topic {Topic}, group {Group}")]
    private static partial void LogConsumerStarted(ILogger logger, string topic, string group);
}
