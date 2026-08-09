using System.ComponentModel.DataAnnotations;

namespace Mediator.Api.Options;

public sealed class MediatorOptions
{
    public const string Section = "Mediator";

    [Range(100, 300_000)]
    public int DefaultTimeoutMs { get; set; } = 30_000;

    [Range(100, 300_000)]
    public int MaxTimeoutMs { get; set; } = 60_000;

    [Range(1, 100_000)]
    public int MaxPendingRequests { get; set; } = 10_000;

    [Range(0, 120_000)]
    public int ShutdownDrainTimeoutMs { get; set; } = 30_000;
}
