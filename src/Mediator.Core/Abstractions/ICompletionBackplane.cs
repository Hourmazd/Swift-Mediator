using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface ICompletionBackplane : IAsyncDisposable
{
    bool IsReady { get; }

    ValueTask PublishCompletionAsync(CompletionMessage message, CancellationToken cancellationToken = default);

    Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken cancellationToken = default);
}
