using System.Net;
using System.Net.Http.Json;
using FluentAssertions;
using Mediator.Api.Services;
using Mediator.Core.Domain;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Mediator.Tests.Integration.Api;

public sealed class MessageEndpointTests : IClassFixture<WebApplicationFactory<Program>>, IDisposable
{
    private readonly WebApplicationFactory<Program> _factory;
    private readonly HttpClient _client;

    public MessageEndpointTests(WebApplicationFactory<Program> factory)
    {
        _factory = factory;
        _client = factory.CreateClient();
    }

    public void Dispose() => _client.Dispose();

    [Fact]
    public async Task Post_ValidMtPayload_Returns200WithMatchingKey()
    {
        var key = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var payload = $"{{3:{{121:{key}}}}}{{4:\n-}}";
        var request = new MediationRequest { CorrelationKey = key, Payload = payload, Format = MessageFormat.Mt };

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
        var request = new MediationRequest { CorrelationKey = key, Payload = payload, Format = MessageFormat.Mx };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var result = await response.Content.ReadFromJsonAsync<MediationResponse>();
        result!.CorrelationKey.Should().Be(key);
        result.Payload.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public async Task Post_EmptyCorrelationKey_Returns400()
    {
        var request = new MediationRequest { CorrelationKey = "", Payload = "some payload" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Post_WhitespaceCorrelationKey_Returns400()
    {
        var request = new MediationRequest { CorrelationKey = "   ", Payload = "some payload" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Post_EmptyPayload_Returns400()
    {
        var key = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var request = new MediationRequest { CorrelationKey = key, Payload = "" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Post_VeryShortTimeout_Returns504()
    {
        await using var factory = new WebApplicationFactory<Program>()
            .WithWebHostBuilder(b => b.ConfigureServices(services =>
            {
                var descriptor = services.FirstOrDefault(
                    d => d.ServiceType == typeof(IHostedService)
                      && d.ImplementationType == typeof(InMemoryBusInitializer));
                if (descriptor is not null)
                    services.Remove(descriptor);
            }));
        using var client = factory.CreateClient();
        var key = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var request = new MediationRequest
        {
            CorrelationKey = key,
            Payload = $"{{3:{{121:{key}}}}}{{4:\n-}}",
            Format = MessageFormat.Mt,
            Timeout = TimeSpan.FromMilliseconds(100),
        };

        var response = await client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.GatewayTimeout);
    }
}
