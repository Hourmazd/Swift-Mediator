using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Tests.Integration.Backplane;

public sealed class SharedBroadcastBackplane : ICompletionBackplane
{
    private readonly List<Func<CompletionMessage, Task>> _handlers = new();

    public bool IsReady => true;
    private readonly object _lock = new();

    public Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken cancellationToken = default)
    {
        lock (_lock)
            _handlers.Add(handler);
        return Task.CompletedTask;
    }

    public async ValueTask PublishCompletionAsync(CompletionMessage message, CancellationToken cancellationToken = default)
    {
        Func<CompletionMessage, Task>[] snapshot;
        lock (_lock)
            snapshot = _handlers.ToArray();

        await Task.WhenAll(Array.ConvertAll(snapshot, h => h(message))).ConfigureAwait(false);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
