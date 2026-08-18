using System.Net;
using System.Net.Http.Json;
using FluentAssertions;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Infrastructure.Bus;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Xunit;

namespace Mediator.Tests.Integration.Backplane;

public sealed class MultiInstanceBackplaneTests : IDisposable
{
    private readonly InMemoryMessageBus _sharedBus = new();
    private readonly SharedBroadcastBackplane _sharedBackplane = new();

    public void Dispose()
    {
        _sharedBus.DisposeAsync().AsTask().GetAwaiter().GetResult();
        _sharedBackplane.DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    [Fact]
    public async Task CrossInstance_CompetingConsumers_AllRequestsComplete()
    {
        await using var factoryA = CreateFactory();
        await using var factoryB = CreateFactory();

        using var cts = new CancellationTokenSource();
        _ = _sharedBus.RunVendorSimulationAsync(cts.Token);

        using var clientA = factoryA.CreateClient();

        const int requestCount = 10;
        var tasks = Enumerable.Range(0, requestCount)
            .Select(_ => SendMtRequest(clientA))
            .ToArray();

        var responses = await Task.WhenAll(tasks);

        cts.Cancel();

        foreach (var response in responses)
        {
            response.StatusCode.Should().Be(HttpStatusCode.OK);
            var body = await response.Content.ReadFromJsonAsync<MediationResponse>();
            body.Should().NotBeNull();
            body!.CorrelationKey.Should().NotBeNullOrEmpty();
        }
    }

    private WebApplicationFactory<Program> CreateFactory() =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
            b.ConfigureServices(services =>
            {
                services.Replace(ServiceDescriptor.Singleton<IInjectBus>(_sharedBus));
                services.Replace(ServiceDescriptor.Singleton<ICaptureBus>(_sharedBus));
                services.Replace(ServiceDescriptor.Singleton<ICompletionBackplane>(_sharedBackplane));
            }));

    private static async Task<HttpResponseMessage> SendMtRequest(HttpClient client)
    {
        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var request = new MediationRequest
        {
            CorrelationKey = uetr,
            Payload = $"{{3:{{121:{uetr}}}}}{{4:\n-}}",
            Format = MessageFormat.Mt,
        };
        return await client.PostAsJsonAsync("/v1/messages", request);
    }
}
