namespace Mediator.Api.Options;

public sealed class BackplaneOptions
{
    public const string Section = "Backplane";

    public BackplaneProvider Provider { get; set; } = BackplaneProvider.InProcess;

    public string ConnectionString { get; set; } = "localhost:6379";

    public string Channel { get; set; } = "mediator:completions";

    public bool PerInstanceChannel { get; set; }
}

public enum BackplaneProvider
{
    InProcess,
    Redis,
}
