using System.Net.Http.Json;
using FluentAssertions;
using Mediator.Core.Domain;
using Mediator.Infrastructure.Bus;
using Mediator.Tests.Performance.Harness;
using NBomber.CSharp;
using Xunit;

namespace Mediator.Tests.Performance.Scenarios;

[Collection("Performance")]
public sealed class SingleInstanceLoadTest
{
    private static readonly bool IsEnabled =
        Environment.GetEnvironmentVariable("RUN_PERF") == "1";

    [Fact]
    public async Task SingleInstance_RampingLoad_NoErrors_P99Under5ms()
    {
        if (!IsEnabled)
            return;

        await using var bus = new InMemoryMessageBus(channelCapacity: 50_000);
        using var cts = new CancellationTokenSource();
        await using var factory = InProcessWebHost.Create(bus);
        _ = bus.RunVendorSimulationAsync(cts.Token);
        using var client = factory.CreateClient();

        var scenario = Scenario.Create("single_instance", async _ =>
        {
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
        .WithWarmUpDuration(TimeSpan.FromSeconds(10))
        .WithLoadSimulations(
            Simulation.Inject(rate: 100,   interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromSeconds(10)),
            Simulation.Inject(rate: 500,   interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromSeconds(10)),
            Simulation.Inject(rate: 1_000, interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromSeconds(60)),
            Simulation.Inject(rate: 500,   interval: TimeSpan.FromSeconds(1), during: TimeSpan.FromSeconds(10))
        );

        var stats = NBomberRunner
            .RegisterScenarios(scenario)
            .Run();

        var scStats = stats.ScenarioStats[0];
        scStats.Fail.Request.Count.Should().Be(0, "no requests should fail");
        scStats.Ok.Latency.Percent99.Should().BeLessThan(5.0,
            "mediator overhead p99 must be < 5ms (NFR N2)");

        await cts.CancelAsync();
    }
}
