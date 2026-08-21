using System.Net;
using System.Net.Http.Json;
using FluentAssertions;
using Mediator.Api.Services;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Infrastructure.Bus;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Mediator.Tests.Integration.Api;

public sealed class MessageEndpointTests : IDisposable
{
    private readonly InMemoryMessageBus _bus = new();
    private readonly WebApplicationFactory<Program> _factory;
    private readonly HttpClient _client;

    public MessageEndpointTests()
    {
        _factory = BuildFactory(_bus, includeVendorSimulation: true);
        _client = _factory.CreateClient();
    }

    public void Dispose()
    {
        _client.Dispose();
        _factory.DisposeAsync().AsTask().GetAwaiter().GetResult();
        _bus.DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    private static WebApplicationFactory<Program> BuildFactory(
        InMemoryMessageBus bus, bool includeVendorSimulation) =>
        new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
            b.ConfigureServices(services =>
            {
                services.AddSingleton(bus);
                services.Replace(ServiceDescriptor.Singleton<IInjectBus>(bus));
                services.Replace(ServiceDescriptor.Singleton<ICaptureBus>(bus));
                var toRemove = services
                    .Where(d => d.ServiceType == typeof(IHostedService) &&
                        (d.ImplementationType == typeof(RabbitMqBusInitializer) ||
                         d.ImplementationType == typeof(IbmMqBusInitializer) ||
                         d.ImplementationType == typeof(InMemoryBusInitializer)))
                    .ToList();
                foreach (var d in toRemove) services.Remove(d);
                if (includeVendorSimulation)
                    services.AddHostedService<InMemoryBusInitializer>();
            }));

    [Fact]
    public async Task Post_ValidMtPayload_Returns200WithMatchingKey()
    {
        var key = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var payload = $"{{3:{{121:{key}}}}}{{4:\n-}}";
        var request = new MediationRequest { Payload = payload, Format = "mt" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var result = await response.Content.ReadFromJsonAsync<MediationResponse>();
        result!.CorrelationKey.Should().Be(key);
        result.Payload.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public async Task Post_ValidMxPayload_Returns200WithMatchingKey()
    {
        var key = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var payload = $"""
            <?xml version="1.0"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <FIToFICstmrCdtTrf><CdtTrfTxInf><PmtId><UETR>{key}</UETR></PmtId></CdtTrfTxInf></FIToFICstmrCdtTrf>
            </Document>
            """;
        var request = new MediationRequest { Payload = payload, Format = "mx" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var result = await response.Content.ReadFromJsonAsync<MediationResponse>();
        result!.CorrelationKey.Should().Be(key);
        result.Payload.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public async Task Post_PayloadWithNoExtractableKey_Returns400()
    {
        var request = new MediationRequest { Payload = "{1:F01BANK}{4:\n-}", Format = "mt" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Post_InvalidFormatString_Returns400()
    {
        var request = new MediationRequest { Payload = "some payload", Format = "xml" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Post_EmptyPayload_Returns400()
    {
        var request = new MediationRequest { Payload = "" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Post_VeryShortTimeout_Returns504()
    {
        await using var bus = new InMemoryMessageBus();
        await using var factory = BuildFactory(bus, includeVendorSimulation: false);
        using var client = factory.CreateClient();
        var key = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var request = new MediationRequest
        {
            Payload = $"{{3:{{121:{key}}}}}{{4:\n-}}",
            Format = "mt",
            Timeout = TimeSpan.FromMilliseconds(100),
        };

        var response = await client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.GatewayTimeout);
    }
}
