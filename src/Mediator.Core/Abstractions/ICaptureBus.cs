using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface ICaptureBus : IAsyncDisposable
{
    IReadOnlyList<string> CaptureDestinations { get; }

    bool IsReady { get; }

    Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default);
}
