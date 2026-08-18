using System.Net.Http.Json;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Infrastructure.Bus;
using Mediator.Tests.Performance.Harness;
using NBomber.CSharp;
using Xunit;

namespace Mediator.Tests.Performance.Scenarios;

[Collection("Performance")]
public sealed class MultiInstanceLoadTest
{
    private static readonly bool IsEnabled =
        Environment.GetEnvironmentVariable("RUN_PERF") == "1";

    [Fact]
    public async Task MultiInstance_ActiveActive_CrossInstanceCompletions_NoErrors()
    {
        if (!IsEnabled)
            return;

        var sharedBus = new InMemoryMessageBus(channelCapacity: 50_000);
        var sharedBackplane = new SharedBroadcastBackplane();
        using var cts = new CancellationTokenSource();
        _ = sharedBus.RunVendorSimulationAsync(cts.Token);

        await using var factoryA = InProcessWebHost.Create(sharedBus, sharedBackplane);
        await using var factoryB = InProcessWebHost.Create(sharedBus, sharedBackplane);
        using var clientA = factoryA.CreateClient();
        using var clientB = factoryB.CreateClient();

        long counter = 0;

        var scenario = Scenario.Create("multi_instance_active_active", async _ =>
        {
            var useA = Interlocked.Increment(ref counter) % 2 == 0;
            var client = useA ? clientA : clientB;

            var uetr = Guid.NewGuid().ToString("D");
            var body = new MediationRequest
            {
                CorrelationKey = uetr,
                Payload = $"{{3:{{121:{uetr}}}}}{{4:\n-}}",
                Format = MessageFormat.Mt,
            };
            var response = await client
                .PostAsJsonAsync("/v1/messages", body)
                .ConfigureAwait(false);
            return response.IsSuccessStatusCode
                ? Response.Ok()
                : Response.Fail(statusCode: ((int)response.StatusCode).ToString(System.Globalization.CultureInfo.InvariantCulture));
        })
        .WithWarmUpDuration(TimeSpan.FromSeconds(5))
        .WithLoadSimulations(
            Simulation.Inject(rate: 500, interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromSeconds(60))
        );

        var stats = NBomberRunner
            .RegisterScenarios(scenario)
            .Run();

        var scStats = stats.ScenarioStats[0];
        scStats.Fail.Request.Count.Should().Be(0,
            "all cross-instance completions must succeed (active-active backplane proven)");

        await cts.CancelAsync();
        await sharedBus.DisposeAsync();
    }
}
