using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface ICompletionBackplane : IAsyncDisposable
{
    // Broadcast a completion signal to all instances.
    ValueTask PublishCompletionAsync(CompletionMessage message, CancellationToken cancellationToken = default);

    // Register a handler to receive completions; returns once subscription is established.
    Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken cancellationToken = default);
}
