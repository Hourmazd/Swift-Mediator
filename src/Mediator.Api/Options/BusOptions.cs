using System.ComponentModel.DataAnnotations;
using Mediator.Core.Domain;

namespace Mediator.Api.Options;

public sealed class BusOptions
{
    public const string Section = "Bus";

    // Applied to both inject and capture when the respective side-specific provider is absent.
    public BusProvider Provider { get; set; } = BusProvider.InMemory;

    // Overrides Provider for the outbound (inject) side only.
    public BusProvider? InjectProvider { get; set; }

    // Overrides Provider for the inbound (capture) side only.
    public BusProvider? CaptureProvider { get; set; }

    public string ConnectionString { get; set; } = "amqp://guest:guest@localhost:5672";

    [Required]
    public string InjectQueue { get; set; } = "mediator.inject";

    // Optional per-format overrides. Falls back to InjectQueue when not set,
    // preserving backward-compatible single-queue behaviour.
    public string MtInjectQueue { get; set; } = string.Empty;
    public string MxInjectQueue { get; set; } = string.Empty;

    public string InjectQueueFor(MessageFormat format) => format switch
    {
        MessageFormat.Mt when !string.IsNullOrEmpty(MtInjectQueue) => MtInjectQueue,
        MessageFormat.Mx when !string.IsNullOrEmpty(MxInjectQueue) => MxInjectQueue,
        _ => InjectQueue,
    };

    public string CaptureQueue { get; set; } = "mediator.capture";

    public string[] ParsedCaptureQueues =>
        CaptureQueue.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

    [Range(1, 64)]
    public int RabbitMqInjectPoolSize { get; set; } = 16;

    public KafkaOptions Kafka { get; set; } = new();

    // Resolved effective providers (not bound from config).
    public BusProvider EffectiveInjectProvider => InjectProvider ?? Provider;
    public BusProvider EffectiveCaptureProvider => CaptureProvider ?? Provider;
}

public sealed class KafkaOptions
{
    public const string Section = "Bus:Kafka";

    [Required]
    public string BootstrapServers { get; set; } = "localhost:9092";

    public string InjectTopic { get; set; } = "mediator.inject";

    public string CaptureTopic { get; set; } = "mediator.capture";

    // All mediator instances must share the same consumer group to compete on the capture topic.
    // The capture topic must have at least as many partitions as mediator replicas.
    public string ConsumerGroup { get; set; } = "mediator";

    // Producer: wait for all ISR replicas to confirm (safest; implies idempotence).
    public string Acks { get; set; } = "all";

    // Producer: time in ms to wait before sending a partial batch. Small non-zero value
    // improves throughput by allowing batching without significant latency impact.
    [Range(0, 1000)]
    public int LingerMs { get; set; } = 5;

    // Producer: maximum bytes per batch per partition.
    [Range(1024, 10_485_760)]
    public int BatchSize { get; set; } = 65_536;

    public string CompressionType { get; set; } = "snappy";

    // Consumer: time in ms before the broker considers the consumer dead.
    [Range(1000, 3_600_000)]
    public int SessionTimeoutMs { get; set; } = 30_000;

    // Consumer: maximum time in ms between polls before the broker evicts the consumer.
    [Range(1000, 3_600_000)]
    public int MaxPollIntervalMs { get; set; } = 300_000;

    // Consumer: how often stored offsets are committed to the broker.
    [Range(100, 60_000)]
    public int AutoCommitIntervalMs { get; set; } = 1_000;

    // Consumer: "latest" starts from the tail (production default); "earliest" replays from the
    // last committed offset (or topic start if no committed offset exists). Use "earliest" with a
    // fresh group.id when debugging to confirm the topic has data.
    public string AutoOffsetReset { get; set; } = "latest";
}

public enum BusProvider
{
    InMemory,
    RabbitMq,
    IbmMq,
    Kafka,
}
