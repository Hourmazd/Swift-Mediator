using Mediator.Infrastructure.Bus;

namespace Mediator.Api.Services;

public sealed class IbmMqBusInitializer : IHostedService
{
    private readonly IbmMqMessageBus _bus;

    public IbmMqBusInitializer(IbmMqMessageBus bus) => _bus = bus;

    public Task StartAsync(CancellationToken cancellationToken) =>
        _bus.InitializeAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
