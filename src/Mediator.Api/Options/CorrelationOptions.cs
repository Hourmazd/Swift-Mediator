namespace Mediator.Api.Options;

public sealed class CorrelationOptions
{
    public const string Section = "Correlation";

    public string MtFieldTag { get; set; } = "121";
    public string MxElementName { get; set; } = "UETR";

    public string? CaptureMtFieldTag { get; set; }
    public string[] CaptureMxElementNames { get; set; } = [];
    public string? CaptureMxElementNamesCsv { get; set; }

    public string ResolvedCaptureMtFieldTag => CaptureMtFieldTag ?? MtFieldTag;

    public IReadOnlyList<string> ResolvedCaptureMxElementNames
    {
        get
        {
            var fromCsv = (CaptureMxElementNamesCsv ?? string.Empty)
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            var merged = CaptureMxElementNames
                .Concat(fromCsv)
                .Where(s => !string.IsNullOrWhiteSpace(s))
                .Distinct(StringComparer.Ordinal)
                .ToArray();
            return merged.Length > 0 ? merged : [MxElementName];
        }
    }
}
