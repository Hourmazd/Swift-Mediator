using System.Net;
using System.Net.Http.Json;
using FluentAssertions;
using Mediator.Api.Services;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Mediator.Tests.Integration.Resilience;

public sealed class ChaosTests : IClassFixture<WebApplicationFactory<Program>>
{
    private readonly WebApplicationFactory<Program> _factory;

    public ChaosTests(WebApplicationFactory<Program> factory)
    {
        _factory = factory;
    }

    [Fact]
    public async Task TimeoutStorm_NoCorrelatorLeaks()
    {
        var correlator = new RequestReplyCorrelator();
        const int count = 500;

        var tasks = Enumerable.Range(0, count)
            .Select(i => $"{i:x8}-0000-4000-8000-000000000000")
            .Select(u => correlator.RegisterAsync(u, TimeSpan.FromMilliseconds(50), CancellationToken.None))
            .ToArray();

        try { await Task.WhenAll(tasks); } catch { }

        correlator.PendingCount.Should().Be(0);
    }

    [Fact]
    public async Task ShuttingDown_NewRequestReturn503()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using var client = factory.CreateClient();

        var signal = factory.Services.GetRequiredService<ShutdownSignal>();
        signal.TriggerShutdown();

        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var request = new MediationRequest
        {
            CorrelationKey = uetr,
            Payload = $"{{3:{{121:{uetr}}}}}{{4:\n-}}",
            Format = MessageFormat.Mt,
        };

        var response = await client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.ServiceUnavailable);
    }

    [Fact]
    public async Task GracefulShutdown_DrainCompletesBeforeTimeout()
    {
        var correlator = new RequestReplyCorrelator();
        var signal = new ShutdownSignal();
        var options = Microsoft.Extensions.Options.Options.Create(
            new Mediator.Api.Options.MediatorOptions { ShutdownDrainTimeoutMs = 5_000 });

        var svc = new GracefulShutdownService(signal, correlator, options);

        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        var pending = correlator.RegisterAsync(uetr, TimeSpan.FromSeconds(10), CancellationToken.None);

        var stopTask = svc.StopAsync(CancellationToken.None);

        correlator.TryComplete(uetr, new CapturedReply(uetr, ReadOnlyMemory<byte>.Empty, 0));

        await stopTask;
        correlator.PendingCount.Should().Be(0);
        signal.IsShuttingDown.Should().BeTrue();

        _ = pending;
    }

    [Fact]
    public async Task GracefulShutdown_DrainDeadlineExceeded_StopsAnyway()
    {
        var correlator = new RequestReplyCorrelator();
        var signal = new ShutdownSignal();
        var options = Microsoft.Extensions.Options.Options.Create(
            new Mediator.Api.Options.MediatorOptions { ShutdownDrainTimeoutMs = 50 });

        var svc = new GracefulShutdownService(signal, correlator, options);

        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        var pending = correlator.RegisterAsync(uetr, TimeSpan.FromSeconds(10), CancellationToken.None);

        var sw = System.Diagnostics.Stopwatch.StartNew();
        await svc.StopAsync(CancellationToken.None);
        sw.Stop();

        sw.ElapsedMilliseconds.Should().BeLessThan(2_000);
        signal.IsShuttingDown.Should().BeTrue();

        _ = pending;
    }
}
