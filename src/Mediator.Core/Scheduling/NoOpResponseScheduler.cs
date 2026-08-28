using Mediator.Core.Abstractions;

namespace Mediator.Core.Scheduling;

public sealed class NoOpResponseScheduler : IResponseScheduler
{
    public static readonly NoOpResponseScheduler Instance = new();
    public ValueTask PaceAsync(CancellationToken ct) => ValueTask.CompletedTask;
}
