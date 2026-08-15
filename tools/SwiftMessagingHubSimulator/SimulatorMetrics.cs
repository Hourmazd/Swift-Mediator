using System.Diagnostics.Metrics;

namespace SwiftMessagingHubSimulator;

public sealed class SimulatorMetrics : IDisposable
{
    private readonly Meter _meter;

    public Counter<long> MessagesReceived { get; }
    public Counter<long> MessagesForwarded { get; }
    public Counter<long> MessagesFailed { get; }
    public Histogram<double> ProcessingLatencyMs { get; }
    public Counter<long> BusReconnects { get; }

    public SimulatorMetrics()
    {
        _meter = new Meter("Simulator");
        MessagesReceived    = _meter.CreateCounter<long>("simulator.messages.received");
        MessagesForwarded   = _meter.CreateCounter<long>("simulator.messages.forwarded");
        MessagesFailed      = _meter.CreateCounter<long>("simulator.messages.failed");
        ProcessingLatencyMs = _meter.CreateHistogram<double>("simulator.processing.latency.ms", unit: "ms");
        BusReconnects       = _meter.CreateCounter<long>("simulator.bus.reconnects");
    }

    public void Dispose() => _meter.Dispose();
}
