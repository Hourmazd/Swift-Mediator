using System.Net;
using System.Net.Http.Json;
using FluentAssertions;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Infrastructure.Bus;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Mediator.Tests.Integration.Api;

public sealed class MessageEndpointTests : IClassFixture<WebApplicationFactory<Program>>, IAsyncLifetime, IDisposable
{
    private readonly WebApplicationFactory<Program> _factory;
    private readonly HttpClient _client;
    private readonly CancellationTokenSource _cts = new();

    public MessageEndpointTests(WebApplicationFactory<Program> factory)
    {
        _factory = factory;
        _client = factory.CreateClient();
    }

    public Task InitializeAsync()
    {
        var bus = (InMemoryMessageBus)_factory.Services.GetRequiredService<IMessageBus>();
        _ = bus.RunVendorSimulationAsync(_cts.Token);
        return Task.CompletedTask;
    }

    public Task DisposeAsync()
    {
        _cts.Cancel();
        return Task.CompletedTask;
    }

    public void Dispose()
    {
        _cts.Dispose();
        _client.Dispose();
    }

    [Fact]
    public async Task Post_ValidMtPayload_Returns200WithMatchingUetr()
    {
        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var payload = $"{{3:{{121:{uetr}}}}}{{4:\n-}}";
        var request = new MediationRequest { Uetr = uetr, Payload = payload, Format = MessageFormat.Mt };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var result = await response.Content.ReadFromJsonAsync<MediationResponse>();
        result!.Uetr.Should().Be(uetr);
        result.Payload.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public async Task Post_ValidMxPayload_Returns200WithMatchingUetr()
    {
        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var payload = $"""
            <?xml version="1.0"?>
            <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
              <FIToFICstmrCdtTrf><CdtTrfTxInf><PmtId><UETR>{uetr}</UETR></PmtId></CdtTrfTxInf></FIToFICstmrCdtTrf>
            </Document>
            """;
        var request = new MediationRequest { Uetr = uetr, Payload = payload, Format = MessageFormat.Mx };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.OK);
        var result = await response.Content.ReadFromJsonAsync<MediationResponse>();
        result!.Uetr.Should().Be(uetr);
        result.Payload.Should().NotBeNullOrEmpty();
    }

    [Fact]
    public async Task Post_InvalidUetr_Returns400()
    {
        var request = new MediationRequest { Uetr = "not-a-uuid", Payload = "some payload" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Post_EmptyPayload_Returns400()
    {
        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var request = new MediationRequest { Uetr = uetr, Payload = "" };

        var response = await _client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.BadRequest);
    }

    [Fact]
    public async Task Post_VeryShortTimeout_Returns504()
    {
        await using var factory = new WebApplicationFactory<Program>();
        using var client = factory.CreateClient();
        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var request = new MediationRequest
        {
            Uetr = uetr,
            Payload = $"{{3:{{121:{uetr}}}}}{{4:\n-}}",
            Format = MessageFormat.Mt,
            Timeout = TimeSpan.FromMilliseconds(100),
        };

        var response = await client.PostAsJsonAsync("/v1/messages", request);

        response.StatusCode.Should().Be(HttpStatusCode.GatewayTimeout);
    }
}
