using System.Diagnostics;
using System.Text;
using Mediator.Api.Options;
using Mediator.Api.Serialization;
using Mediator.Api.Services;
using Mediator.Core.Abstractions;
using Mediator.Core.Backplane;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Mediator.Core.Validation;
using Mediator.Infrastructure.Backplane;
using Mediator.Infrastructure.Bus;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddOptions<MediatorOptions>()
    .BindConfiguration(MediatorOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddOptions<BackplaneOptions>()
    .BindConfiguration(BackplaneOptions.Section);

var busProvider = builder.Configuration.GetValue<BusProvider>(
    $"{BusOptions.Section}:{nameof(BusOptions.Provider)}");

if (busProvider == BusProvider.RabbitMq)
{
    var busOpts = builder.Configuration.GetSection(BusOptions.Section).Get<BusOptions>() ?? new BusOptions();
    builder.Services.AddSingleton(
        new RabbitMqMessageBus(busOpts.ConnectionString, busOpts.InjectQueue, busOpts.CaptureQueue));
    builder.Services.AddSingleton<IMessageBus>(sp => sp.GetRequiredService<RabbitMqMessageBus>());
    builder.Services.AddHostedService<RabbitMqBusInitializer>();
}
else
{
    builder.Services.AddSingleton<IMessageBus, InMemoryMessageBus>();
}
builder.Services.AddSingleton<IRequestReplyCorrelator, RequestReplyCorrelator>();

var backplaneProvider = builder.Configuration.GetValue<BackplaneProvider>(
    $"{BackplaneOptions.Section}:{nameof(BackplaneOptions.Provider)}");

if (backplaneProvider == BackplaneProvider.Redis)
{
    var connStr = builder.Configuration.GetValue<string>(
        $"{BackplaneOptions.Section}:{nameof(BackplaneOptions.ConnectionString)}")
        ?? "localhost:6379";
    var channel = builder.Configuration.GetValue<string>(
        $"{BackplaneOptions.Section}:{nameof(BackplaneOptions.Channel)}")
        ?? "mediator:completions";
    builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(connStr));
    builder.Services.AddSingleton<ICompletionBackplane>(sp =>
        new RedisCompletionBackplane(sp.GetRequiredService<IConnectionMultiplexer>(), channel));
}
else
{
    builder.Services.AddSingleton<ICompletionBackplane, InProcessCompletionBackplane>();
}
builder.Services.AddSingleton<IUetrExtractor, MxUetrExtractor>();
builder.Services.AddHostedService<CaptureService>();

builder.Services.AddSingleton<ShutdownSignal>();
builder.Services.AddHostedService<GracefulShutdownService>();

builder.Services.AddHealthChecks()
    .AddCheck<ReadinessHealthCheck>("readiness");

builder.Services.ConfigureHttpJsonOptions(o =>
    o.SerializerOptions.TypeInfoResolverChain.Insert(0, ApiJsonContext.Default));

builder.WebHost.ConfigureKestrel(k =>
    k.Limits.MaxRequestBodySize = 1024 * 1024);

var app = builder.Build();

app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready");

app.MapPost("/v1/messages", async (
    MediationRequest request,
    HttpContext httpContext,
    IRequestReplyCorrelator correlator,
    IMessageBus bus,
    ICompletionBackplane backplane,
    ShutdownSignal shutdownSignal,
    IOptions<MediatorOptions> opts,
    CancellationToken ct) =>
{
    if (!UetrValidator.TryNormalize(request.Uetr, out var uetr))
        return Results.Problem(
            detail: "UETR must be a well-formed UUID v4.",
            statusCode: StatusCodes.Status400BadRequest);

    if (string.IsNullOrWhiteSpace(request.Payload))
        return Results.Problem(
            detail: "Payload is required.",
            statusCode: StatusCodes.Status400BadRequest);

    if (shutdownSignal.IsShuttingDown)
        return Results.Problem(
            detail: "Server shutting down.",
            statusCode: StatusCodes.Status503ServiceUnavailable);

    if (!bus.IsReady || !backplane.IsReady)
        return Results.Problem(
            detail: "Bus or backplane unavailable.",
            statusCode: StatusCodes.Status503ServiceUnavailable);

    var options = opts.Value;

    if (correlator.PendingCount >= options.MaxPendingRequests)
        return Results.Problem(
            detail: "Server saturated; retry later.",
            statusCode: StatusCodes.Status429TooManyRequests);

    var timeoutMs = request.Timeout.HasValue
        ? (int)Math.Min(request.Timeout.Value.TotalMilliseconds, options.MaxTimeoutMs)
        : options.DefaultTimeoutMs;

    var sw = Stopwatch.StartNew();
    try
    {
        var replyTask = correlator.RegisterAsync(uetr, TimeSpan.FromMilliseconds(timeoutMs), ct);
        await bus.PublishAsync(
            new BusMessage(Encoding.UTF8.GetBytes(request.Payload), request.Format), ct)
            .ConfigureAwait(false);
        var reply = await replyTask.ConfigureAwait(false);
        sw.Stop();

        httpContext.Response.Headers["X-Correlation-UETR"] = reply.Uetr;
        httpContext.Response.Headers["X-Processing-Time-Ms"] = sw.ElapsedMilliseconds.ToString(System.Globalization.CultureInfo.InvariantCulture);

        return Results.Ok(new MediationResponse
        {
            Uetr = reply.Uetr,
            Payload = Encoding.UTF8.GetString(reply.Payload.Span),
            Latency = sw.Elapsed,
        });
    }
    catch (OperationCanceledException) when (ct.IsCancellationRequested)
    {
        throw;
    }
    catch (OperationCanceledException)
    {
        return Results.Problem(
            detail: "Request timed out.",
            statusCode: StatusCodes.Status504GatewayTimeout);
    }
    catch (Exception)
    {
        return Results.Problem(
            detail: "Bus or backplane unavailable.",
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
});

app.Run();

public partial class Program { }
