namespace SwiftMessagingHubSimulator;

internal static partial class SimulatorLog
{
    [LoggerMessage(Level = LogLevel.Information,
        Message = "Connecting to {ConnectionString}, queues {InjectQueue} → {CaptureQueue}")]
    internal static partial void Connecting(ILogger logger, string connectionString, string injectQueue, string captureQueue);

    [LoggerMessage(Level = LogLevel.Information,
        Message = "Simulator started: {ConsumerCount} consumers on {InjectQueue} → {CaptureQueue}, latency {MinMs}–{MaxMs} ms")]
    internal static partial void Started(ILogger logger, int consumerCount, string injectQueue, string captureQueue, int minMs, int maxMs);

    [LoggerMessage(Level = LogLevel.Critical, Message = "Simulator failed")]
    internal static partial void FatalError(ILogger logger, Exception ex);

    [LoggerMessage(Level = LogLevel.Information, Message = "Simulator stopped")]
    internal static partial void Stopped(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "RabbitMQ connection lost — auto-recovery in progress")]
    internal static partial void ConnectionLost(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "RabbitMQ connection recovered")]
    internal static partial void ConnectionRecovered(ILogger logger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Received {Uetr} from inject queue")]
    internal static partial void Received(ILogger logger, string uetr);

    [LoggerMessage(Level = LogLevel.Information, Message = "Published reply for {Uetr} after {DelayMs} ms")]
    internal static partial void Forwarded(ILogger logger, string uetr, int delayMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "UETR extraction failed; message dead-lettered")]
    internal static partial void ExtractionFailed(ILogger logger);

    [LoggerMessage(Level = LogLevel.Error, Message = "Error processing message")]
    internal static partial void ProcessingError(ILogger logger, Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Nack failed — channel may be closing")]
    internal static partial void NackFailed(ILogger logger, Exception ex);
}
