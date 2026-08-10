using Mediator.Infrastructure.Bus;

namespace Mediator.Api.Services;

public sealed class InMemoryBusInitializer : IHostedService, IDisposable
{
    private readonly InMemoryMessageBus _bus;
    private readonly CancellationTokenSource _cts = new();

    public InMemoryBusInitializer(InMemoryMessageBus bus) => _bus = bus;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _ = _bus.RunVendorSimulationAsync(_cts.Token);
        return Task.CompletedTask;
    }

    public async Task StopAsync(CancellationToken cancellationToken) =>
        await _cts.CancelAsync().ConfigureAwait(false);

    public void Dispose() => _cts.Dispose();
}
