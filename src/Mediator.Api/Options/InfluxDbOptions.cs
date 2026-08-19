namespace Mediator.Api.Options;

public sealed class InfluxDbOptions
{
    public const string Section = "InfluxDb";

    public string Url { get; init; } = string.Empty;
    public string Token { get; init; } = string.Empty;
    public string Org { get; init; } = "swift-mediator";
    public string Bucket { get; init; } = "mediator";
    public int WriteIntervalMs { get; init; } = 5000;

    public bool IsConfigured => !string.IsNullOrWhiteSpace(Url) && !string.IsNullOrWhiteSpace(Token);
}
