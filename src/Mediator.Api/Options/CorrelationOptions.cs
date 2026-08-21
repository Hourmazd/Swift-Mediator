namespace Mediator.Api.Options;

public sealed class CorrelationOptions
{
    public const string Section = "Correlation";

    public string InjectMtFieldTags { get; set; } = "121";
    public string InjectMxElementNames { get; set; } = "UETR";

    public string CaptureMtFieldTags { get; set; } = "";
    public string CaptureMxElementNames { get; set; } = "";

    public IReadOnlyList<string> ResolvedInjectMtFieldTags
    {
        get
        {
            var tags = InjectMtFieldTags
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            return tags.Length > 0 ? tags : ["121"];
        }
    }

    public IReadOnlyList<string> ResolvedInjectMxElementNames
    {
        get
        {
            var names = InjectMxElementNames
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            return names.Length > 0 ? names : ["UETR"];
        }
    }

    public IReadOnlyList<string> ResolvedCaptureMtFieldTags
    {
        get
        {
            var tags = CaptureMtFieldTags
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            return tags.Length > 0 ? tags : ResolvedInjectMtFieldTags;
        }
    }

    public IReadOnlyList<string> ResolvedCaptureMxElementNames
    {
        get
        {
            var names = CaptureMxElementNames
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            return names.Length > 0 ? names : ResolvedInjectMxElementNames;
        }
    }
}
