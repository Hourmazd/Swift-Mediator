using System.Diagnostics;
using System.Text;
using Mediator.Api;
using Mediator.Api.Observability;
using Mediator.Api.Options;
using Mediator.Api.Serialization;
using Mediator.Api.Services;
using Mediator.Core.Abstractions;
using Mediator.Core.Backplane;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Mediator.Core.Observability;
using Mediator.Core.Scheduling;
using Mediator.Infrastructure.Backplane;
using Mediator.Infrastructure.Bus;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using Scalar.AspNetCore;
using Serilog;
using StackExchange.Redis;

var minThreads = Math.Max(32, Environment.ProcessorCount * 8);
ThreadPool.SetMinThreads(minThreads, minThreads);

var environmentName = Environment.GetEnvironmentVariable("ENVIRONMENT_NAME") ?? "unknown";

var builder = WebApplication.CreateBuilder(args);

builder.Host.UseSerilog((ctx, lc) => lc
    .ReadFrom.Configuration(ctx.Configuration)
    .Enrich.FromLogContext()
    .Enrich.WithProperty("InstanceId", InstanceId.Value)
    .Enrich.WithProperty("Environment", environmentName));

builder.Services.AddOptions<MediatorOptions>()
    .BindConfiguration(MediatorOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddOptions<BackplaneOptions>()
    .BindConfiguration(BackplaneOptions.Section);

builder.Services.AddOptions<BusOptions>()
    .BindConfiguration(BusOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

var schedulingOpts = builder.Configuration
    .GetSection(ResponseSchedulingOptions.Section)
    .Get<ResponseSchedulingOptions>() ?? new ResponseSchedulingOptions();

builder.Services.AddOptions<ResponseSchedulingOptions>()
    .BindConfiguration(ResponseSchedulingOptions.Section)
    .ValidateDataAnnotations()
    .Validate(o => !o.Enabled || o.MaxPaceMs >= o.MinPaceMs,
        "ResponseScheduling:MaxPaceMs must be >= MinPaceMs when enabled")
    .ValidateOnStart();

builder.Services.AddSingleton<IResponseScheduler>(
    schedulingOpts is { Enabled: true }
        ? new ResponseScheduler(schedulingOpts.MinPaceMs, schedulingOpts.MaxPaceMs)
        : NoOpResponseScheduler.Instance);

builder.Services.AddSingleton<IRequestReplyCorrelator, RequestReplyCorrelator>();
builder.Services.AddSingleton<MediatorMetrics>();
builder.Services.AddOptions<InfluxDbOptions>()
    .BindConfiguration(InfluxDbOptions.Section);
builder.Services.AddHostedService<InfluxDbMetricsWriter>();

var busOpts = builder.Configuration.GetSection(BusOptions.Section).Get<BusOptions>() ?? new BusOptions();
var ibmOpts = builder.Configuration.GetSection(IbmMqOptions.Section).Get<IbmMqOptions>() ?? new IbmMqOptions();
var injectProvider = busOpts.EffectiveInjectProvider;
var captureProvider = busOpts.EffectiveCaptureProvider;

// Register one singleton concrete per distinct provider that is actually needed.
// For single-bus (injectProvider == captureProvider), the same instance serves both sides.
if (injectProvider == BusProvider.RabbitMq || captureProvider == BusProvider.RabbitMq)
{
    builder.Services.AddSingleton(sp =>
        new RabbitMqMessageBus(
            busOpts.ConnectionString,
            busOpts.InjectQueueFor(MessageFormat.Mt),
            busOpts.InjectQueueFor(MessageFormat.Mx),
            busOpts.ParsedCaptureQueues,
            busOpts.RabbitMqInjectPoolSize,
            sp.GetRequiredService<MediatorMetrics>(),
            sp.GetRequiredService<ILogger<RabbitMqMessageBus>>()));
    builder.Services.AddHostedService<RabbitMqBusInitializer>();
}
if (injectProvider == BusProvider.IbmMq || captureProvider == BusProvider.IbmMq)
{
    builder.Services.AddSingleton(sp =>
        new IbmMqMessageBus(
            ibmOpts.Host, ibmOpts.Port, ibmOpts.Channel, ibmOpts.QueueManager,
            ibmOpts.UserId, ibmOpts.Password,
            busOpts.InjectQueueFor(MessageFormat.Mt),
            busOpts.InjectQueueFor(MessageFormat.Mx),
            busOpts.ParsedCaptureQueues,
            ibmOpts.CaptureSessionCount, ibmOpts.InjectPoolSize, ibmOpts.CaptureWaitIntervalMs,
            usedForInject: injectProvider == BusProvider.IbmMq,
            sp.GetRequiredService<MediatorMetrics>(),
            sp.GetRequiredService<ILogger<IbmMqMessageBus>>()));
    builder.Services.AddHostedService<IbmMqBusInitializer>();
}
if (injectProvider == BusProvider.Kafka)
{
    builder.Services.AddSingleton(sp =>
        new KafkaInjectBus(
            busOpts.Kafka.BootstrapServers,
            busOpts.Kafka.InjectTopic,
            busOpts.Kafka.Acks,
            busOpts.Kafka.LingerMs,
            busOpts.Kafka.BatchSize,
            busOpts.Kafka.CompressionType,
            sp.GetRequiredService<MediatorMetrics>(),
            sp.GetRequiredService<ILogger<KafkaInjectBus>>()));
}
if (captureProvider == BusProvider.Kafka)
{
    var maxPending = builder.Configuration.GetValue<int>(
        $"{MediatorOptions.Section}:{nameof(MediatorOptions.MaxPendingRequests)}",
        defaultValue: 10_000);
    builder.Services.AddSingleton(sp =>
        new KafkaCaptureBus(
            busOpts.Kafka.BootstrapServers,
            busOpts.Kafka.CaptureTopic.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries),
            busOpts.Kafka.ConsumerGroup,
            busOpts.Kafka.SessionTimeoutMs,
            busOpts.Kafka.MaxPollIntervalMs,
            busOpts.Kafka.AutoCommitIntervalMs,
            busOpts.Kafka.AutoOffsetReset,
            channelCapacity: maxPending,
            sp.GetRequiredService<MediatorMetrics>(),
            sp.GetRequiredService<ILogger<KafkaCaptureBus>>()));
}
if (injectProvider == BusProvider.InMemory || captureProvider == BusProvider.InMemory)
{
    builder.Services.AddSingleton<InMemoryMessageBus>();
    builder.Services.AddHostedService<InMemoryBusInitializer>();
}

// Wire IInjectBus and ICaptureBus to the resolved concrete singletons.
builder.Services.AddSingleton<IInjectBus>(sp => injectProvider switch
{
    BusProvider.RabbitMq => (IInjectBus)sp.GetRequiredService<RabbitMqMessageBus>(),
    BusProvider.IbmMq    => sp.GetRequiredService<IbmMqMessageBus>(),
    BusProvider.Kafka    => sp.GetRequiredService<KafkaInjectBus>(),
    _                    => sp.GetRequiredService<InMemoryMessageBus>(),
});
builder.Services.AddSingleton<ICaptureBus>(sp => captureProvider switch
{
    BusProvider.RabbitMq => (ICaptureBus)sp.GetRequiredService<RabbitMqMessageBus>(),
    BusProvider.IbmMq    => sp.GetRequiredService<IbmMqMessageBus>(),
    BusProvider.Kafka    => sp.GetRequiredService<KafkaCaptureBus>(),
    _                    => sp.GetRequiredService<InMemoryMessageBus>(),
});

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
    var redisOptions = ConfigurationOptions.Parse(connStr);
    redisOptions.AbortOnConnectFail = false;
    redisOptions.ConnectTimeout = 2000;
    redisOptions.ConnectRetry = 10;
    redisOptions.ReconnectRetryPolicy = new LinearRetry(1000);
    builder.Services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(redisOptions));
    builder.Services.AddSingleton<ICompletionBackplane>(sp =>
        new RedisCompletionBackplane(
            sp.GetRequiredService<IConnectionMultiplexer>(),
            channel,
            sp.GetRequiredService<ILogger<RedisCompletionBackplane>>()));
}
else
{
    builder.Services.AddSingleton<ICompletionBackplane, InProcessCompletionBackplane>();
}

var correlationOpts = builder.Configuration.GetSection(CorrelationOptions.Section).Get<CorrelationOptions>() ?? new CorrelationOptions();

var injectExtractor = new CompositeCorrelationKeyExtractor(
    correlationOpts.ResolvedInjectMxElementNames
        .SelectMany(name => new ICorrelationKeyExtractor[]
        {
            new MxCorrelationKeyExtractor(name),
            new RawTextCorrelationKeyExtractor(name),
        })
        .Concat(correlationOpts.ResolvedInjectMtFieldTags
            .Select(tag => (ICorrelationKeyExtractor)new MtCorrelationKeyExtractor(tag))));
builder.Services.AddSingleton<IInjectKeyExtractor>(injectExtractor);

var captureExtractors = correlationOpts.ResolvedCaptureMxElementNames
    .SelectMany(name => new ICorrelationKeyExtractor[]
    {
        new MxCorrelationKeyExtractor(name),
        new RawTextCorrelationKeyExtractor(name),
    })
    .Concat(correlationOpts.ResolvedCaptureMtFieldTags
        .Select(tag => (ICorrelationKeyExtractor)new MtCorrelationKeyExtractor(tag)));
builder.Services.AddSingleton<ICaptureKeyExtractor>(new CompositeCorrelationKeyExtractor(captureExtractors));

builder.Services.AddHostedService<CaptureService>();
builder.Services.AddSingleton<ShutdownSignal>();
builder.Services.AddHostedService<GracefulShutdownService>();

builder.Services.AddHealthChecks()
    .AddCheck<ReadinessHealthCheck>("readiness");

builder.Services.AddOpenTelemetry()
    .ConfigureResource(r => r
        .AddService(serviceName: "mediator")
        .AddAttributes([
            new KeyValuePair<string, object>("environment", environmentName),
            new KeyValuePair<string, object>("instance.id", InstanceId.Value),
        ]))
    .WithTracing(tracing => tracing
        .AddAspNetCoreInstrumentation()
        .AddSource("Mediator"))
    .WithMetrics(metrics => metrics
        .AddMeter("Mediator")
        .AddAspNetCoreInstrumentation()
        .AddPrometheusExporter());

builder.Services.AddOpenApi(options =>
{
    options.AddDocumentTransformer((doc, _, _) =>
    {
        doc.Info.Title = "Swift Mediator API";
        doc.Info.Version = "v1";
        doc.Info.Description =
            "Async request/reply mediator for SWIFT vendor performance testing. " +
            "Converts an HTTP POST into a message-bus round-trip correlated by a caller-supplied string key. " +
            "The caller supplies a pre-built MT or MX payload; the mediator injects it, " +
            "awaits the vendor's transformed reply on the capture queue, and returns it.";
        return Task.CompletedTask;
    });
});

builder.Services.ConfigureHttpJsonOptions(o =>
    o.SerializerOptions.TypeInfoResolverChain.Insert(0, ApiJsonContext.Default));

builder.WebHost.ConfigureKestrel(k =>
    k.Limits.MaxRequestBodySize = 1024 * 1024);

var app = builder.Build();

var startupLogger = app.Services.GetRequiredService<ILogger<Program>>();
MediatorLog.CorrelationConfigResolved(startupLogger,
    string.Join(", ", correlationOpts.ResolvedInjectMtFieldTags),
    string.Join(", ", correlationOpts.ResolvedInjectMxElementNames),
    string.Join(", ", correlationOpts.ResolvedCaptureMtFieldTags),
    string.Join(", ", correlationOpts.ResolvedCaptureMxElementNames));

if (app.Environment.IsDevelopment())
{
    app.MapOpenApi();
    app.MapScalarApiReference();
    app.MapGet("/", () => Results.Redirect("/scalar/v1")).ExcludeFromDescription();
}

app.MapPrometheusScrapingEndpoint().ExcludeFromDescription();
app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false }).ExcludeFromDescription();
app.MapHealthChecks("/health/ready").ExcludeFromDescription();

app.MapPost("/v1/messages", async (
    MediationRequest request,
    HttpContext httpContext,
    IRequestReplyCorrelator correlator,
    IInjectBus injectBus,
    ICaptureBus captureBus,
    ICompletionBackplane backplane,
    IInjectKeyExtractor keyExtractor,
    ShutdownSignal shutdownSignal,
    MediatorMetrics metrics,
    IOptions<MediatorOptions> opts,
    IResponseScheduler scheduler,
    ILogger<Program> logger,
    CancellationToken ct) =>
{
    MessageFormat? format = request.Format?.ToLowerInvariant() switch
    {
        "mx" => MessageFormat.Mx,
        null or "" or "mt" => MessageFormat.Mt,
        _ => null,
    };
    if (format is null)
    {
        return Results.Problem(
            detail: "Format must be 'mt' or 'mx'.",
            statusCode: StatusCodes.Status400BadRequest);
    }

    if (string.IsNullOrWhiteSpace(request.Payload))
    {
        metrics.RequestsRejected.Add(1, new KeyValuePair<string, object?>("reason", "empty_payload"));
        MediatorLog.EmptyPayload(logger);
        return Results.Problem(
            detail: "Payload is required.",
            statusCode: StatusCodes.Status400BadRequest);
    }

    var payloadBytes = Encoding.UTF8.GetBytes(request.Payload);
    if (!keyExtractor.TryExtract(payloadBytes, format.Value, out var key))
    {
        metrics.RequestsRejected.Add(1, new KeyValuePair<string, object?>("reason", "invalid_correlation_key"));
        MediatorLog.InvalidCorrelationKey(logger);
        return Results.Problem(
            detail: "Could not extract correlation key from payload.",
            statusCode: StatusCodes.Status400BadRequest);
    }

    if (format.Value == MessageFormat.Mt && payloadBytes.Length > 0 && payloadBytes[0] == (byte)'<')
        MediatorLog.InjectFormatMismatch(logger, request.Format ?? "mt");

    using var _ = logger.BeginScope(new { Key = key });

    if (shutdownSignal.IsShuttingDown)
    {
        metrics.RequestsRejected.Add(1, new KeyValuePair<string, object?>("reason", "shutting_down"));
        MediatorLog.RejectedShuttingDown(logger);
        return Results.Problem(
            detail: "Server shutting down.",
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    if (!injectBus.IsReady || !backplane.IsReady)
    {
        metrics.RequestsRejected.Add(1, new KeyValuePair<string, object?>("reason", "bus_unavailable"));
        MediatorLog.RejectedBusUnavailable(logger, injectBus.IsReady, captureBus.IsReady, backplane.IsReady);
        return Results.Problem(
            detail: "Bus or backplane unavailable.",
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }

    var options = opts.Value;

    if (correlator.PendingCount >= options.MaxPendingRequests)
    {
        metrics.RequestsRejected.Add(1, new KeyValuePair<string, object?>("reason", "saturated"));
        MediatorLog.RejectedSaturated(logger, correlator.PendingCount);
        return Results.Problem(
            detail: "Server saturated; retry later.",
            statusCode: StatusCodes.Status429TooManyRequests);
    }

    Activity.Current?.SetTag("correlation.key", key);
    Activity.Current?.SetTag("instance.id", InstanceId.Value);
    metrics.RequestsStarted.Add(1);

    var timeoutMs = request.Timeout.HasValue
        ? (int)Math.Min(request.Timeout.Value.TotalMilliseconds, options.MaxTimeoutMs)
        : options.DefaultTimeoutMs;

    var sw = Stopwatch.StartNew();
    try
    {
        var replyTask = correlator.RegisterAsync(key, TimeSpan.FromMilliseconds(timeoutMs), ct);
        await injectBus.PublishAsync(
            new BusMessage(payloadBytes, format.Value), ct)
            .ConfigureAwait(false);
        var reply = await replyTask.ConfigureAwait(false);
        sw.Stop();

        await scheduler.PaceAsync(ct).ConfigureAwait(false);

        metrics.RequestsSucceeded.Add(1);
        metrics.RequestLatencyMs.Record(sw.Elapsed.TotalMilliseconds,
            new KeyValuePair<string, object?>("outcome", "success"));
        Activity.Current?.SetTag("outcome", "success");

        httpContext.Response.Headers["X-Correlation-Key"] = reply.CorrelationKey;
        httpContext.Response.Headers["X-Processing-Time-Ms"] = sw.ElapsedMilliseconds.ToString(System.Globalization.CultureInfo.InvariantCulture);

        return Results.Ok(new MediationResponse
        {
            CorrelationKey = reply.CorrelationKey,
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
        sw.Stop();
        metrics.RequestsTimedOut.Add(1);
        metrics.RequestLatencyMs.Record(sw.Elapsed.TotalMilliseconds,
            new KeyValuePair<string, object?>("outcome", "timeout"));
        MediatorLog.RequestTimeout(logger, key);
        Activity.Current?.SetStatus(ActivityStatusCode.Error, "timeout");
        Activity.Current?.SetTag("outcome", "timeout");
        return Results.Problem(
            detail: "Request timed out.",
            statusCode: StatusCodes.Status504GatewayTimeout);
    }
    catch (InvalidOperationException)
    {
        sw.Stop();
        metrics.RequestsRejected.Add(1, new KeyValuePair<string, object?>("reason", "duplicate_key"));
        MediatorLog.DuplicateKey(logger, key);
        Activity.Current?.SetTag("outcome", "duplicate");
        return Results.Problem(
            detail: "A request with this UETR is already in-flight.",
            statusCode: StatusCodes.Status400BadRequest);
    }
    catch (Exception ex)
    {
        sw.Stop();
        metrics.RequestsFailed.Add(1);
        metrics.RequestLatencyMs.Record(sw.Elapsed.TotalMilliseconds,
            new KeyValuePair<string, object?>("outcome", "error"));
        MediatorLog.RequestError(logger, ex, key);
        Activity.Current?.SetStatus(ActivityStatusCode.Error);
        Activity.Current?.SetTag("outcome", "error");
        return Results.Problem(
            detail: "Bus or backplane unavailable.",
            statusCode: StatusCodes.Status503ServiceUnavailable);
    }
})
.WithTags("Messages")
.WithSummary("Submit a message for async mediation")
.WithDescription(
    "Injects the caller-supplied MT or MX payload onto the message bus and awaits the vendor's " +
    "transformed reply on the shared capture queue. Correlation is by a string key extracted from " +
    "the payload, which must be supplied by the caller and survive the vendor transformation unchanged. " +
    "Response headers: X-Correlation-Key, X-Processing-Time-Ms.")
.Produces<MediationResponse>(StatusCodes.Status200OK)
.ProducesProblem(StatusCodes.Status400BadRequest)
.ProducesProblem(StatusCodes.Status429TooManyRequests)
.ProducesProblem(StatusCodes.Status503ServiceUnavailable)
.ProducesProblem(StatusCodes.Status504GatewayTimeout);

app.Run();

public partial class Program { }
