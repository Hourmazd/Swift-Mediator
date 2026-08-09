using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface IMessageBus : IAsyncDisposable
{
    string InjectDestination { get; }
    string CaptureDestination { get; }
    ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default);

    // Starts a long-lived capture consumer; completes when the consumer has stopped.
    Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default);
}
