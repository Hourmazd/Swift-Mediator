using System.ComponentModel.DataAnnotations;

namespace Mediator.Api.Options;

public sealed class ResponseSchedulingOptions
{
    public const string Section = "ResponseScheduling";

    public bool Enabled { get; set; }

    [Range(0, 60_000)]
    public int MinPaceMs { get; set; }

    [Range(0, 60_000)]
    public int MaxPaceMs { get; set; }
}
