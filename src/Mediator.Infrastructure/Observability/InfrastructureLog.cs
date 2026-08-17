using Microsoft.Extensions.Logging;

namespace Mediator.Infrastructure.Observability;

internal static partial class InfrastructureLog
{
    [LoggerMessage(10, LogLevel.Warning, "RabbitMQ connection lost")]
    internal static partial void RabbitMqConnectionLost(ILogger logger);

    [LoggerMessage(11, LogLevel.Information, "RabbitMQ connection recovered")]
    internal static partial void RabbitMqConnectionRecovered(ILogger logger);

    [LoggerMessage(12, LogLevel.Warning, "IBM MQ connection lost")]
    internal static partial void IbmMqConnectionLost(ILogger logger);

    [LoggerMessage(15, LogLevel.Warning, "IBM MQ connection attempt failed")]
    internal static partial void IbmMqConnectionFailed(ILogger logger, Exception ex);

    [LoggerMessage(13, LogLevel.Information, "IBM MQ connection recovered")]
    internal static partial void IbmMqConnectionRecovered(ILogger logger);
}
