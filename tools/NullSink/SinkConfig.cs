using System.Globalization;

namespace NullSink;

/// <summary>
/// Environment-driven configuration, using the same variable names as the mediator so a single
/// ConfigMap shape covers both.
/// </summary>
internal sealed record SinkConfig(
    string Provider,
    string ConnectionString,
    string InjectQueue,
    string CaptureQueue,
    string IbmMqHost,
    int IbmMqPort,
    string IbmMqChannel,
    string IbmMqQueueManager,
    string IbmMqUserId,
    string IbmMqPassword,
    int CaptureSessionCount,
    int DelayMs,
    int PayloadBytes)
{
    public static SinkConfig FromEnvironment() => new(
        Provider: Get("Bus__Provider", "RabbitMq"),
        ConnectionString: Get("Bus__ConnectionString", "amqp://guest:guest@localhost:5672"),
        InjectQueue: Get("Bus__InjectQueue", "mediator.inject"),
        CaptureQueue: Get("Bus__CaptureQueue", "mediator.capture"),
        IbmMqHost: Get("Bus__IbmMq__Host", "localhost"),
        IbmMqPort: GetInt("Bus__IbmMq__Port", 1414),
        IbmMqChannel: Get("Bus__IbmMq__Channel", "DEV.APP.SVRCONN"),
        IbmMqQueueManager: Get("Bus__IbmMq__QueueManager", "QM1"),
        IbmMqUserId: Get("Bus__IbmMq__UserId", "app"),
        IbmMqPassword: Get("Bus__IbmMq__Password", string.Empty),
        CaptureSessionCount: GetInt("Bus__IbmMq__CaptureSessionCount", 4),
        DelayMs: GetInt("NullSink__DelayMs", 0),
        PayloadBytes: GetInt("NullSink__PayloadBytes", 0));

    private static string Get(string key, string fallback) =>
        Environment.GetEnvironmentVariable(key) is { Length: > 0 } value ? value : fallback;

    private static int GetInt(string key, int fallback) =>
        int.TryParse(Get(key, string.Empty), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : fallback;
}
