using System.Diagnostics.Metrics;
using InfluxDB.Client;
using InfluxDB.Client.Api.Domain;
using InfluxDB.Client.Writes;
using Mediator.Api.Options;
using Mediator.Core.Abstractions;
using Microsoft.Extensions.Options;

namespace Mediator.Api.Observability;

public sealed partial class InfluxDbMetricsWriter : BackgroundService
{
    private long _requestsStarted;
    private long _requestsSucceeded;
    private long _requestsTimedOut;
    private long _requestsFailed;
    private long _requestsRejected;
    private long _busReconnects;
    private long _backplaneRelays;
    private long _backplaneCompletionsReceived;
    private long _backplaneCompletionsLocal;
    private long _capturesDropped;
    private long _backplaneRelayFailed;
    private long _captureExtractionFailed;
    private long _latencyCount;
    private long _latencySumUs;

    private readonly MeterListener _listener;
    private readonly IRequestReplyCorrelator _correlator;
    private readonly InfluxDbOptions _options;
    private readonly string _instanceId;
    private readonly string _environment;
    private readonly ILogger<InfluxDbMetricsWriter> _logger;

    public InfluxDbMetricsWriter(
        IRequestReplyCorrelator correlator,
        IOptions<InfluxDbOptions> options,
        ILogger<InfluxDbMetricsWriter> logger)
    {
        _correlator = correlator;
        _options = options.Value;
        _logger = logger;
        _instanceId = InstanceId.Value;
        _environment = Environment.GetEnvironmentVariable("ENVIRONMENT_NAME") ?? "unknown";

        _listener = new MeterListener();
        _listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == "Mediator")
                l.EnableMeasurementEvents(instrument);
        };
        _listener.SetMeasurementEventCallback<long>(OnLongMeasurement);
        _listener.SetMeasurementEventCallback<double>(OnDoubleMeasurement);
        _listener.Start();
    }

    private void OnLongMeasurement(Instrument instrument, long measurement,
        ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
    {
        switch (instrument.Name)
        {
            case "mediator.requests.started":               Interlocked.Add(ref _requestsStarted, measurement); break;
            case "mediator.requests.succeeded":             Interlocked.Add(ref _requestsSucceeded, measurement); break;
            case "mediator.requests.timedout":              Interlocked.Add(ref _requestsTimedOut, measurement); break;
            case "mediator.requests.failed":                Interlocked.Add(ref _requestsFailed, measurement); break;
            case "mediator.requests.rejected":              Interlocked.Add(ref _requestsRejected, measurement); break;
            case "mediator.bus.reconnects":                 Interlocked.Add(ref _busReconnects, measurement); break;
            case "mediator.backplane.relays":               Interlocked.Add(ref _backplaneRelays, measurement); break;
            case "mediator.backplane.completions.received": Interlocked.Add(ref _backplaneCompletionsReceived, measurement); break;
            case "mediator.backplane.completions.local":    Interlocked.Add(ref _backplaneCompletionsLocal, measurement); break;
            case "mediator.captures.dropped":               Interlocked.Add(ref _capturesDropped, measurement); break;
            case "mediator.backplane.relay.failed":         Interlocked.Add(ref _backplaneRelayFailed, measurement); break;
            case "mediator.captures.extraction_failed":     Interlocked.Add(ref _captureExtractionFailed, measurement); break;
        }
    }

    private void OnDoubleMeasurement(Instrument instrument, double measurement,
        ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
    {
        if (instrument.Name != "mediator.requests.latency.ms") return;
        Interlocked.Increment(ref _latencyCount);
        Interlocked.Add(ref _latencySumUs, (long)(measurement * 1000));
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.IsConfigured)
            return;

        using var client = new InfluxDBClient(_options.Url, _options.Token);
        var writeApi = client.GetWriteApiAsync();
        var interval = TimeSpan.FromMilliseconds(_options.WriteIntervalMs);

        LogStarted(_options.WriteIntervalMs, _options.Bucket);

        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(interval, stoppingToken).ConfigureAwait(false);
            await WriteAsync(writeApi, stoppingToken).ConfigureAwait(false);
        }
    }

    private async Task WriteAsync(WriteApiAsync writeApi, CancellationToken ct)
    {
        try
        {
            var latencyCount = Interlocked.Read(ref _latencyCount);
            var latencySumUs = Interlocked.Read(ref _latencySumUs);
            var avgLatencyMs = latencyCount > 0 ? latencySumUs / 1000.0 / latencyCount : 0.0;

            var point = PointData.Measurement("mediator")
                .Tag("environment", _environment)
                .Tag("instance", _instanceId)
                .Field("requests_started",               Interlocked.Read(ref _requestsStarted))
                .Field("requests_succeeded",             Interlocked.Read(ref _requestsSucceeded))
                .Field("requests_timed_out",             Interlocked.Read(ref _requestsTimedOut))
                .Field("requests_failed",                Interlocked.Read(ref _requestsFailed))
                .Field("requests_rejected",              Interlocked.Read(ref _requestsRejected))
                .Field("requests_inflight",              (long)_correlator.PendingCount)
                .Field("latency_count",                  latencyCount)
                .Field("latency_sum_ms",                 latencySumUs / 1000.0)
                .Field("latency_avg_ms",                 avgLatencyMs)
                .Field("bus_reconnects",                 Interlocked.Read(ref _busReconnects))
                .Field("backplane_relays",               Interlocked.Read(ref _backplaneRelays))
                .Field("backplane_completions_received", Interlocked.Read(ref _backplaneCompletionsReceived))
                .Field("backplane_completions_local",    Interlocked.Read(ref _backplaneCompletionsLocal))
                .Field("captures_dropped",               Interlocked.Read(ref _capturesDropped))
                .Field("backplane_relay_failed",         Interlocked.Read(ref _backplaneRelayFailed))
                .Field("capture_extraction_failed",      Interlocked.Read(ref _captureExtractionFailed))
                .Timestamp(DateTime.UtcNow, WritePrecision.Ms);

            await writeApi.WritePointAsync(point, _options.Bucket, _options.Org, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex)
        {
            LogWriteFailed(ex);
        }
    }

    [LoggerMessage(Level = LogLevel.Information, Message = "InfluxDB metrics writer started; interval={IntervalMs}ms bucket={Bucket}")]
    private partial void LogStarted(int intervalMs, string bucket);

    [LoggerMessage(Level = LogLevel.Warning, Message = "InfluxDB write failed")]
    private partial void LogWriteFailed(Exception ex);

    public override void Dispose()
    {
        _listener.Dispose();
        base.Dispose();
    }
}
