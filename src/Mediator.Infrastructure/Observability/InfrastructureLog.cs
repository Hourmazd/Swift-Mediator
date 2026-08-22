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

    [LoggerMessage(16, LogLevel.Information, "IBM MQ capture consumers started: {SessionCount} session(s) on [{Queues}]")]
    internal static partial void IbmMqConsumersStarted(ILogger logger, int sessionCount, string queues);

    [LoggerMessage(17, LogLevel.Debug, "IBM MQ {MessageType} message received on queue {Queue}")]
    internal static partial void IbmMqMessageReceived(ILogger logger, string messageType, string queue);

    [LoggerMessage(18, LogLevel.Warning, "IBM MQ message of unhandled type {MessageType} on queue {Queue} — discarded")]
    internal static partial void IbmMqUnknownMessageType(ILogger logger, string messageType, string queue);

    [LoggerMessage(19, LogLevel.Warning, "IBM MQ relay channel full — captured message dropped")]
    internal static partial void IbmMqRelayChannelFull(ILogger logger);

    [LoggerMessage(20, LogLevel.Debug, "IBM MQ message published to {Queue}, {Bytes} bytes")]
    internal static partial void IbmMqPublished(ILogger logger, string queue, int bytes);

    [LoggerMessage(21, LogLevel.Information, "IBM MQ poll session up on {Queue} (session {Session}, qmgr {Qmgr}, channel {Channel}, reconnect #{Reconnects})")]
    internal static partial void IbmMqPollSessionUp(ILogger logger, string queue, string qmgr, string channel, int session, int reconnects);

    [LoggerMessage(22, LogLevel.Warning, "IBM MQ poll session lost on {Queue} — reason {Reason} ({ReasonName}), compCode {CompCode}, uptime {UptimeSec}s, msgs {MsgsThisConn}, reconnect #{Reconnects} (session {Session}, qmgr {Qmgr}, channel {Channel})")]
    internal static partial void IbmMqPollSessionLost(ILogger logger, string queue, string qmgr, string channel, int session, int reason, string reasonName, int compCode, int uptimeSec, int msgsThisConn, int reconnects);

    [LoggerMessage(24, LogLevel.Debug, "IBM MQ conversion warning on {Queue} — reason {Reason} ({ReasonName}); connection healthy, continuing")]
    internal static partial void IbmMqConversionWarning(ILogger logger, string queue, int reason, string reasonName);

    [LoggerMessage(25, LogLevel.Warning, "IBM MQ poison message {MsgId} on {Queue} — {WarningCount} consecutive conversion warnings (reason {Reason} / {ReasonName}), skipping")]
    internal static partial void IbmMqPoisonMessageSkipped(ILogger logger, string queue, string msgId, int warningCount, int reason, string reasonName);

    [LoggerMessage(23, LogLevel.Debug, "IBM MQ message preview ({MessageType}, {Bytes} bytes) on {Queue}: {Preview}")]
    internal static partial void IbmMqMessagePreview(ILogger logger, string messageType, int bytes, string queue, string preview);
}
