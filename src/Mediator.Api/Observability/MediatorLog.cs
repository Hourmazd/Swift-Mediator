using Microsoft.Extensions.Logging;

namespace Mediator.Api.Observability;

internal static partial class MediatorLog
{
    [LoggerMessage(1, LogLevel.Warning, "Request timed out, key: {Key}")]
    internal static partial void RequestTimeout(ILogger logger, string key);

    [LoggerMessage(2, LogLevel.Error, "Request failed, key: {Key}")]
    internal static partial void RequestError(ILogger logger, Exception ex, string key);

    [LoggerMessage(3, LogLevel.Warning, "Capture channel full, drop key: {Key}")]
    internal static partial void CaptureDrop(ILogger logger, string key);

    [LoggerMessage(4, LogLevel.Debug, "Completion relayed to backplane, key: {Key}")]
    internal static partial void BackplaneRelay(ILogger logger, string key);

    [LoggerMessage(5, LogLevel.Warning, "Correlation key could not be extracted from payload")]
    internal static partial void InvalidCorrelationKey(ILogger logger);

    [LoggerMessage(6, LogLevel.Warning, "Empty payload rejected")]
    internal static partial void EmptyPayload(ILogger logger);

    [LoggerMessage(7, LogLevel.Warning, "Request rejected — server is shutting down")]
    internal static partial void RejectedShuttingDown(ILogger logger);

    [LoggerMessage(8, LogLevel.Warning, "Request rejected — bus or backplane unavailable (inject={InjectReady}, capture={CaptureReady}, backplane={BackplaneReady})")]
    internal static partial void RejectedBusUnavailable(ILogger logger, bool injectReady, bool captureReady, bool backplaneReady);

    [LoggerMessage(9, LogLevel.Warning, "Request rejected — server saturated ({PendingCount} in-flight)")]
    internal static partial void RejectedSaturated(ILogger logger, int pendingCount);

    [LoggerMessage(10, LogLevel.Warning, "Duplicate key rejected — request already in-flight, key: {Key}")]
    internal static partial void DuplicateKey(ILogger logger, string key);

    [LoggerMessage(11, LogLevel.Warning, "Captured message has no extractable correlation key — discarded (sniffed format: {Format}, body bytes: {BodyBytes})")]
    internal static partial void CaptureExtractionFailed(ILogger logger, string format, int bodyBytes);

    [LoggerMessage(12, LogLevel.Error, "Backplane publish failed — in-flight request may not complete")]
    internal static partial void BackplanePublishFailed(ILogger logger, Exception ex);

    [LoggerMessage(13, LogLevel.Debug, "Capture key extracted: {Key}, format: {Format}")]
    internal static partial void CaptureKeyExtracted(ILogger logger, string key, string format);

    [LoggerMessage(14, LogLevel.Information, "Correlation config — inject: Mt=[{InjectMtFieldTags}] Mx=[{InjectMxElementNames}] | capture: Mt=[{CaptureMtFieldTags}] Mx=[{CaptureMxElementNames}]")]
    internal static partial void CorrelationConfigResolved(ILogger logger, string injectMtFieldTags, string injectMxElementNames, string captureMtFieldTags, string captureMxElementNames);

    [LoggerMessage(15, LogLevel.Warning, "Inject format mismatch: caller declared '{DeclaredFormat}' but payload appears to be XML — extraction succeeded via XML path")]
    internal static partial void InjectFormatMismatch(ILogger logger, string declaredFormat);

    [LoggerMessage(16, LogLevel.Debug, "Captured raw body (format: {Format}, {BodyBytes} bytes): {Body}")]
    internal static partial void CaptureRawBody(ILogger logger, string format, int bodyBytes, string body);
}
