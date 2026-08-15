using System.Diagnostics.Metrics;
using Mediator.Core.Abstractions;

namespace Mediator.Core.Observability;

public sealed class MediatorMetrics : IDisposable
{
    private readonly Meter _meter;

    public Counter<long> RequestsStarted { get; }
    public Counter<long> RequestsSucceeded { get; }
    public Counter<long> RequestsTimedOut { get; }
    public Counter<long> RequestsFailed { get; }
    public Histogram<double> RequestLatencyMs { get; }
    public Counter<long> BusReconnects { get; }
    public Counter<long> BackplaneRelays { get; }
    public Counter<long> BackplaneCompletionsReceived { get; }
    public Counter<long> BackplaneCompletionsLocal { get; }
    public Counter<long> CapturesDropped { get; }
    public Counter<long> RequestsRejected { get; }
    public Counter<long> BackplaneRelayFailed { get; }
    public Counter<long> CaptureExtractionFailed { get; }

    public MediatorMetrics(IRequestReplyCorrelator correlator)
    {
        _meter = new Meter("Mediator");
        RequestsStarted = _meter.CreateCounter<long>("mediator.requests.started");
        RequestsSucceeded = _meter.CreateCounter<long>("mediator.requests.succeeded");
        RequestsTimedOut = _meter.CreateCounter<long>("mediator.requests.timedout");
        RequestsFailed = _meter.CreateCounter<long>("mediator.requests.failed");
        RequestLatencyMs = _meter.CreateHistogram<double>("mediator.requests.latency.ms", unit: "ms");
        BusReconnects = _meter.CreateCounter<long>("mediator.bus.reconnects");
        BackplaneRelays = _meter.CreateCounter<long>("mediator.backplane.relays");
        BackplaneCompletionsReceived = _meter.CreateCounter<long>("mediator.backplane.completions.received");
        BackplaneCompletionsLocal = _meter.CreateCounter<long>("mediator.backplane.completions.local");
        CapturesDropped = _meter.CreateCounter<long>("mediator.captures.dropped");
        RequestsRejected        = _meter.CreateCounter<long>("mediator.requests.rejected");
        BackplaneRelayFailed    = _meter.CreateCounter<long>("mediator.backplane.relay.failed");
        CaptureExtractionFailed = _meter.CreateCounter<long>("mediator.captures.extraction_failed");
        _meter.CreateObservableGauge("mediator.requests.inflight", () => correlator.PendingCount);
    }

    public void Dispose() => _meter.Dispose();
}
