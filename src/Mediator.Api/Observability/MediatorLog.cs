using Microsoft.Extensions.Logging;

namespace Mediator.Api.Observability;

internal static partial class MediatorLog
{
    [LoggerMessage(1, LogLevel.Warning, "Request timed out, UETR: {Uetr}")]
    internal static partial void RequestTimeout(ILogger logger, string uetr);

    [LoggerMessage(2, LogLevel.Error, "Request failed, UETR: {Uetr}")]
    internal static partial void RequestError(ILogger logger, Exception ex, string uetr);

    [LoggerMessage(3, LogLevel.Warning, "Capture channel full, drop UETR: {Uetr}")]
    internal static partial void CaptureDrop(ILogger logger, string uetr);

    [LoggerMessage(4, LogLevel.Debug, "Completion relayed to backplane, UETR: {Uetr}")]
    internal static partial void BackplaneRelay(ILogger logger, string uetr);

    [LoggerMessage(5, LogLevel.Warning, "Invalid UETR rejected: '{RawUetr}'")]
    internal static partial void InvalidUetr(ILogger logger, string rawUetr);

    [LoggerMessage(6, LogLevel.Warning, "Empty payload rejected, UETR: {Uetr}")]
    internal static partial void EmptyPayload(ILogger logger, string uetr);

    [LoggerMessage(7, LogLevel.Warning, "Request rejected — server is shutting down")]
    internal static partial void RejectedShuttingDown(ILogger logger);

    [LoggerMessage(8, LogLevel.Warning, "Request rejected — bus or backplane unavailable")]
    internal static partial void RejectedBusUnavailable(ILogger logger);

    [LoggerMessage(9, LogLevel.Warning, "Request rejected — server saturated ({PendingCount} in-flight)")]
    internal static partial void RejectedSaturated(ILogger logger, int pendingCount);

    [LoggerMessage(10, LogLevel.Warning, "Duplicate UETR rejected — request already in-flight, UETR: {Uetr}")]
    internal static partial void DuplicateUetr(ILogger logger, string uetr);

    [LoggerMessage(11, LogLevel.Warning, "Captured message has no extractable UETR — discarded")]
    internal static partial void CaptureExtractionFailed(ILogger logger);

    [LoggerMessage(12, LogLevel.Error, "Backplane publish failed — in-flight request may not complete")]
    internal static partial void BackplanePublishFailed(ILogger logger, Exception ex);
}
