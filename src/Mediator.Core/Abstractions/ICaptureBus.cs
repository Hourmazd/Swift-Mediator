using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface ICaptureBus : IAsyncDisposable
{
    string CaptureDestination { get; }

    bool IsReady { get; }

    Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default);
}
