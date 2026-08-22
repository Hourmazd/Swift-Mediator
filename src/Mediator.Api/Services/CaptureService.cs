using System.Text;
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
    private readonly ICaptureKeyExtractor _keyExtractor;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<CaptureService> _logger;
    private readonly Channel<(string Key, ReadOnlyMemory<byte> Payload, long Ticks)> _queue;

    public CaptureService(
        ICompletionBackplane backplane,
        ICaptureBus bus,
        IRequestReplyCorrelator correlator,
        ICaptureKeyExtractor keyExtractor,
        MediatorMetrics metrics,
        ILogger<CaptureService> logger,
        IOptions<MediatorOptions> options)
    {
        _backplane = backplane;
        _bus = bus;
        _correlator = correlator;
        _keyExtractor = keyExtractor;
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
        await foreach (var (key, payload, ticks) in _queue.Reader
            .ReadAllAsync(CancellationToken.None).ConfigureAwait(false))
        {
            try
            {
                await _backplane.PublishCompletionAsync(
                    new CompletionMessage(key, payload, ticks), CancellationToken.None).ConfigureAwait(false);
                _metrics.BackplaneRelays.Add(1);
                MediatorLog.BackplaneRelay(_logger, key);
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
        if (_correlator.TryComplete(msg.CorrelationKey, new CapturedReply(msg.CorrelationKey, msg.Payload, msg.CapturedUtcTicks)))
            _metrics.BackplaneCompletionsLocal.Add(1);
        return Task.CompletedTask;
    }

    private Task OnCaptured(BusMessage msg, CancellationToken ct)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
            MediatorLog.CaptureRawBody(_logger, msg.Format.ToString(), msg.Body.Length,
                Encoding.UTF8.GetString(msg.Body.Span));

        if (!_keyExtractor.TryExtract(msg.Body.Span, msg.Format, out var key))
        {
            _metrics.CaptureExtractionFailed.Add(1);
            MediatorLog.CaptureExtractionFailed(_logger, msg.Format.ToString(), msg.Body.Length);
            return Task.CompletedTask;
        }

        MediatorLog.CaptureKeyExtracted(_logger, key, msg.Format.ToString());

        if (!_queue.Writer.TryWrite((key, msg.Body, DateTime.UtcNow.Ticks)))
        {
            _metrics.CapturesDropped.Add(1);
            MediatorLog.CaptureDrop(_logger, key);
        }

        return Task.CompletedTask;
    }
}
