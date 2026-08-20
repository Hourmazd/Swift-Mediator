using System.ComponentModel.DataAnnotations;

namespace SwiftMessagingHubSimulator;

public sealed class SimulatorOptions : IValidatableObject
{
    public const string Section = "Simulator";

    [Required]
    public string ConnectionString { get; set; } = "amqp://guest:guest@localhost:5672";

    [Required]
    public string InjectQueue { get; set; } = "mediator.inject";

    public string MtInjectQueue { get; set; } = string.Empty;
    public string MxInjectQueue { get; set; } = string.Empty;

    public IReadOnlyList<string> DistinctInjectQueues
    {
        get
        {
            var queues = new List<string> { InjectQueue };
            if (!string.IsNullOrEmpty(MtInjectQueue) && !queues.Contains(MtInjectQueue))
                queues.Add(MtInjectQueue);
            if (!string.IsNullOrEmpty(MxInjectQueue) && !queues.Contains(MxInjectQueue))
                queues.Add(MxInjectQueue);
            return queues;
        }
    }

    [Required]
    public string CaptureQueue { get; set; } = "mediator.capture";

    [Range(1, 100)]
    public int ConsumerCount { get; set; } = 4;

    [Range(0, 60_000)]
    public int MinLatencyMs { get; set; } = 10;

    [Range(0, 60_000)]
    public int MaxLatencyMs { get; set; } = 50;

    [Required]
    public string MtFieldTag { get; set; } = "121";

    public IEnumerable<ValidationResult> Validate(ValidationContext validationContext)
    {
        if (MaxLatencyMs < MinLatencyMs)
            yield return new ValidationResult(
                $"{nameof(MaxLatencyMs)} must be >= {nameof(MinLatencyMs)}.",
                [nameof(MaxLatencyMs)]);
    }
}
