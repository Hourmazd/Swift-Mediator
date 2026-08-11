namespace SwiftMessagingHubSimulator;

internal static partial class SimulatorLog
{
    [LoggerMessage(Level = LogLevel.Information,
        Message = "Simulator started: {ConsumerCount} consumers on {InjectQueue} → {CaptureQueue}, latency {MinMs}–{MaxMs} ms")]
    internal static partial void Started(ILogger logger, int consumerCount, string injectQueue, string captureQueue, int minMs, int maxMs);

    [LoggerMessage(Level = LogLevel.Information, Message = "Simulator stopped")]
    internal static partial void Stopped(ILogger logger);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Forwarded {Uetr} with {DelayMs} ms simulated latency")]
    internal static partial void Forwarded(ILogger logger, string uetr, int delayMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "UETR extraction failed; message dead-lettered")]
    internal static partial void ExtractionFailed(ILogger logger);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error processing message")]
    internal static partial void ProcessingError(ILogger logger, Exception ex);
}
