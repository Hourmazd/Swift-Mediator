using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface IInjectBus : IAsyncDisposable
{
    IReadOnlyList<string> InjectDestinations { get; }

    bool IsReady { get; }

    ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default);
}
