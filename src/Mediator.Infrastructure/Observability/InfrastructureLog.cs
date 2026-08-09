using Microsoft.Extensions.Logging;

namespace Mediator.Infrastructure.Observability;

internal static partial class InfrastructureLog
{
    [LoggerMessage(10, LogLevel.Warning, "RabbitMQ connection lost")]
    internal static partial void RabbitMqConnectionLost(ILogger logger);

    [LoggerMessage(11, LogLevel.Information, "RabbitMQ connection recovered")]
    internal static partial void RabbitMqConnectionRecovered(ILogger logger);
}
