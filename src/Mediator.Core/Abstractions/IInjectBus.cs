using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface IInjectBus : IAsyncDisposable
{
    string InjectDestination { get; }

    bool IsReady { get; }

    ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default);
}
