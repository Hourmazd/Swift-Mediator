namespace Mediator.Api.Options;

public sealed class BusOptions
{
    public const string Section = "Bus";

    public BusProvider Provider { get; set; } = BusProvider.InMemory;

    public string ConnectionString { get; set; } = "amqp://guest:guest@localhost:5672";

    public string InjectQueue { get; set; } = "mediator.inject";

    public string CaptureQueue { get; set; } = "mediator.capture";
}

public enum BusProvider
{
    InMemory,
    RabbitMq,
    IbmMq,
}
