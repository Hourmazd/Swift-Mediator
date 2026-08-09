using Mediator.Infrastructure.Bus;
using Microsoft.Extensions.Hosting;

namespace Mediator.Api.Services;

public sealed class RabbitMqBusInitializer : IHostedService
{
    private readonly RabbitMqMessageBus _bus;

    public RabbitMqBusInitializer(RabbitMqMessageBus bus) => _bus = bus;

    public Task StartAsync(CancellationToken cancellationToken) =>
        _bus.InitializeAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
