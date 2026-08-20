namespace Mediator.Api.Options;

public sealed class IbmMqOptions
{
    public const string Section = "Bus:IbmMq";

    public string Host { get; set; } = "localhost";

    public int Port { get; set; } = 1414;

    public string Channel { get; set; } = "DEV.APP.SVRCONN";

    public string QueueManager { get; set; } = "QM1";

    public string UserId { get; set; } = "app";

    public string Password { get; set; } = string.Empty;

    public int CaptureSessionCount { get; set; } = 2;

    public int InjectPoolSize { get; set; } = 4;

    public int CaptureWaitIntervalMs { get; set; } = 5_000;
}
