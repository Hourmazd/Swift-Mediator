namespace Mediator.Api.Options;

public sealed class CorrelationOptions
{
    public const string Section = "Correlation";

    public string MtFieldTag { get; set; } = "121";
    public string MxElementName { get; set; } = "UETR";
}
