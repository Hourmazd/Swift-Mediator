using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Core.Backplane;

public sealed class InProcessCompletionBackplane : ICompletionBackplane
{
    private volatile Func<CompletionMessage, Task>? _handler;

    public bool IsReady => true;

    public Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken cancellationToken = default)
    {
        _handler = handler;
        return Task.CompletedTask;
    }

    public async ValueTask PublishCompletionAsync(CompletionMessage message, CancellationToken cancellationToken = default)
    {
        var handler = _handler;
        if (handler is not null)
            await handler(message).ConfigureAwait(false);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
