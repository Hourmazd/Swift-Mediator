namespace Mediator.Api;

internal static class InstanceId
{
    internal static readonly string Value =
        Environment.GetEnvironmentVariable("POD_NAME") ?? Guid.NewGuid().ToString("D");
}
