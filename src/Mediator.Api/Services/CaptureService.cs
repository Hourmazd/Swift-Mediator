using System.Threading.Channels;
using Mediator.Api.Observability;
using Mediator.Api.Options;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Observability;
using Microsoft.Extensions.Options;

namespace Mediator.Api.Services;

public sealed class CaptureService : BackgroundService
{
    private readonly ICompletionBackplane _backplane;
    private readonly ICaptureBus _bus;
    private readonly IRequestReplyCorrelator _correlator;
    private readonly IUetrExtractor _uetrExtractor;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<CaptureService> _logger;
    private readonly Channel<(string Uetr, ReadOnlyMemory<byte> Payload, long Ticks)> _queue;

    public CaptureService(
        ICompletionBackplane backplane,
        ICaptureBus bus,
        IRequestReplyCorrelator correlator,
        IUetrExtractor uetrExtractor,
        MediatorMetrics metrics,
        ILogger<CaptureService> logger,
        IOptions<MediatorOptions> options)
    {
        _backplane = backplane;
        _bus = bus;
        _correlator = correlator;
        _uetrExtractor = uetrExtractor;
        _metrics = metrics;
        _logger = logger;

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
                _metrics.BackplaneRelays.Add(1);
                MediatorLog.BackplaneRelay(_logger, uetr);
            }
            catch (Exception ex)
            {
                _metrics.BackplaneRelayFailed.Add(1);
                MediatorLog.BackplanePublishFailed(_logger, ex);
            }
        }
    }

    private Task OnCompletion(CompletionMessage msg)
    {
        _metrics.BackplaneCompletionsReceived.Add(1);
        if (_correlator.TryComplete(msg.Uetr, new CapturedReply(msg.Uetr, msg.Payload, msg.CapturedUtcTicks)))
            _metrics.BackplaneCompletionsLocal.Add(1);
        return Task.CompletedTask;
    }

    private Task OnCaptured(BusMessage msg, CancellationToken ct)
    {
        if (!_uetrExtractor.TryExtract(msg.Body.Span, msg.Format, out var uetr))
        {
            _metrics.CaptureExtractionFailed.Add(1);
            MediatorLog.CaptureExtractionFailed(_logger);
            return Task.CompletedTask;
        }

        if (!_queue.Writer.TryWrite((uetr, msg.Body, DateTime.UtcNow.Ticks)))
        {
            _metrics.CapturesDropped.Add(1);
            MediatorLog.CaptureDrop(_logger, uetr);
        }

        return Task.CompletedTask;
    }
}
