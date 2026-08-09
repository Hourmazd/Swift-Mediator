using System.Threading.Channels;
using Mediator.Api.Options;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Microsoft.Extensions.Options;

namespace Mediator.Api.Services;

public sealed class CaptureService : BackgroundService
{
    private readonly ICompletionBackplane _backplane;
    private readonly IMessageBus _bus;
    private readonly IRequestReplyCorrelator _correlator;
    private readonly IUetrExtractor _uetrExtractor;
    private readonly Channel<(string Uetr, ReadOnlyMemory<byte> Payload, long Ticks)> _queue;

    public CaptureService(
        ICompletionBackplane backplane,
        IMessageBus bus,
        IRequestReplyCorrelator correlator,
        IUetrExtractor uetrExtractor,
        IOptions<MediatorOptions> options)
    {
        _backplane = backplane;
        _bus = bus;
        _correlator = correlator;
        _uetrExtractor = uetrExtractor;

        _queue = Channel.CreateBounded<(string, ReadOnlyMemory<byte>, long)>(
            new BoundedChannelOptions(options.Value.MaxPendingRequests)
            {
                FullMode = BoundedChannelFullMode.DropWrite,
                SingleReader = true,
                SingleWriter = false,
                AllowSynchronousContinuations = false,
            });
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _backplane.SubscribeAsync(OnCompletion, stoppingToken).ConfigureAwait(false);

        var processTask = ProcessQueueAsync();

        try
        {
            await _bus.StartCaptureConsumerAsync(OnCaptured, stoppingToken).ConfigureAwait(false);
        }
        finally
        {
            _queue.Writer.TryComplete();
            await processTask.ConfigureAwait(false);
        }
    }

    private async Task ProcessQueueAsync()
    {
        await foreach (var (uetr, payload, ticks) in _queue.Reader
            .ReadAllAsync(CancellationToken.None).ConfigureAwait(false))
        {
            try
            {
                await _backplane.PublishCompletionAsync(
                    new CompletionMessage(uetr, payload, ticks), CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort; if backplane publish fails the pending request times out naturally.
            }
        }
    }

    private Task OnCompletion(CompletionMessage msg)
    {
        _correlator.TryComplete(msg.Uetr, new CapturedReply(msg.Uetr, msg.Payload, msg.CapturedUtcTicks));
        return Task.CompletedTask;
    }

    private Task OnCaptured(BusMessage msg, CancellationToken ct)
    {
        if (!_uetrExtractor.TryExtract(msg.Body.Span, msg.Format, out var uetr))
            return Task.CompletedTask;

        _queue.Writer.TryWrite((uetr, msg.Body, DateTime.UtcNow.Ticks));
        return Task.CompletedTask;
    }
}
