using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface IMessageBus : IAsyncDisposable
{
    string InjectDestination { get; }

    string CaptureDestination { get; }

    bool IsReady { get; }

    ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default);

    Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default);
}
