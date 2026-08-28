using Mediator.Core.Abstractions;

namespace Mediator.Core.Scheduling;

public sealed class ResponseScheduler : IResponseScheduler
{
    private readonly int _minMs;
    private readonly int _rangeMs;

    public ResponseScheduler(int minMs, int maxMs)
    {
        _minMs = minMs;
        _rangeMs = maxMs - minMs;
    }

    public ValueTask PaceAsync(CancellationToken ct)
    {
        var ms = _rangeMs > 0 ? _minMs + Random.Shared.Next(_rangeMs + 1) : _minMs;
        return ms > 0 ? new ValueTask(Task.Delay(ms, ct)) : ValueTask.CompletedTask;
    }
}
