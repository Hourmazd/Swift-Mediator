using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Api.Services;

public sealed class CaptureService : BackgroundService
{
    private readonly ICompletionBackplane _backplane;
    private readonly IMessageBus _bus;
    private readonly IRequestReplyCorrelator _correlator;
    private readonly IUetrExtractor _uetrExtractor;

    public CaptureService(
        ICompletionBackplane backplane,
        IMessageBus bus,
        IRequestReplyCorrelator correlator,
        IUetrExtractor uetrExtractor)
    {
        _backplane = backplane;
        _bus = bus;
        _correlator = correlator;
        _uetrExtractor = uetrExtractor;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _backplane.SubscribeAsync(OnCompletion, stoppingToken).ConfigureAwait(false);
        await _bus.StartCaptureConsumerAsync(OnCaptured, stoppingToken).ConfigureAwait(false);
    }

    private Task OnCompletion(CompletionMessage msg)
    {
        _correlator.TryComplete(msg.Uetr, new CapturedReply(msg.Uetr, msg.Payload, msg.CapturedUtcTicks));
        return Task.CompletedTask;
    }

    private async Task OnCaptured(BusMessage msg, CancellationToken ct)
    {
        if (!_uetrExtractor.TryExtract(msg.Body.Span, msg.Format, out var uetr))
            return;

        await _backplane.PublishCompletionAsync(
            new CompletionMessage(uetr, msg.Body, DateTime.UtcNow.Ticks), ct).ConfigureAwait(false);
    }
}
