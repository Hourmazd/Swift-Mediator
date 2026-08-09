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
}
