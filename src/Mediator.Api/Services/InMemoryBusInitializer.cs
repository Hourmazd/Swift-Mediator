using Mediator.Infrastructure.Bus;

namespace Mediator.Api.Services;

public sealed class InMemoryBusInitializer : IHostedService, IDisposable
{
    private readonly InMemoryMessageBus _bus;
    private readonly CancellationTokenSource _cts = new();
    private Task? _simulation;

    public InMemoryBusInitializer(InMemoryMessageBus bus) => _bus = bus;

    public Task StartAsync(CancellationToken cancellationToken)
    {
        _simulation = _bus.RunVendorSimulationAsync(_cts.Token);
        return Task.CompletedTask;
    }

    // Cancelling is not enough on its own. The simulation loop is still unwinding out of
    // ReadAllAsync, which holds a registration on this token source, and the host disposes this
    // service as soon as StopAsync returns - so the dispose can land while that registration is
    // still live and throw ObjectDisposedException on a background thread. Awaiting the loop
    // also observes its cancellation instead of leaving it on an orphaned task.
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        try
        {
            await _cts.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            // Dispose was called before StopAsync; the CTS is already cancelled and cleaned up.
            return;
        }

        if (_simulation is null) return;

        try
        {
            await _simulation.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // expected - this is how the loop ends
        }
    }

    public void Dispose()
    {
        _cts.Cancel();
        _cts.Dispose();
    }
}
