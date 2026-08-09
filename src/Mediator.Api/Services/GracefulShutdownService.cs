using Mediator.Api.Options;
using Mediator.Core.Abstractions;
using Microsoft.Extensions.Options;

namespace Mediator.Api.Services;

public sealed class GracefulShutdownService : IHostedService
{
    private readonly ShutdownSignal _signal;
    private readonly IRequestReplyCorrelator _correlator;
    private readonly IOptions<MediatorOptions> _options;

    public GracefulShutdownService(
        ShutdownSignal signal,
        IRequestReplyCorrelator correlator,
        IOptions<MediatorOptions> options)
    {
        _signal = signal;
        _correlator = correlator;
        _options = options;
    }

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _signal.TriggerShutdown();

        using var cts = new CancellationTokenSource(
            TimeSpan.FromMilliseconds(_options.Value.ShutdownDrainTimeoutMs));

        try
        {
            while (_correlator.PendingCount > 0)
            {
                await Task.Delay(10, cts.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) { }
    }
}
