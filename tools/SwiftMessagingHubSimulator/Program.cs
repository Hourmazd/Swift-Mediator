using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using Serilog;
using SwiftMessagingHubSimulator;

var environmentName = Environment.GetEnvironmentVariable("ENVIRONMENT_NAME") ?? "unknown";

var builder = WebApplication.CreateBuilder(args);

builder.WebHost.ConfigureKestrel(k => k.ListenAnyIP(9091));

Log.Logger = new LoggerConfiguration()
    .ReadFrom.Configuration(builder.Configuration)
    .Enrich.FromLogContext()
    .Enrich.WithProperty("Environment", environmentName)
    .CreateLogger();

builder.Host.UseSerilog(Log.Logger, dispose: true);

builder.Services.AddOptions<SimulatorOptions>()
    .BindConfiguration(SimulatorOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddSingleton<SimulatorMetrics>();

builder.Services.AddOpenTelemetry()
    .ConfigureResource(r => r
        .AddService(serviceName: "simulator")
        .AddAttributes([
            new KeyValuePair<string, object>("environment", environmentName),
        ]))
    .WithMetrics(m => m
        .AddMeter("Simulator")
        .AddPrometheusExporter());

builder.Services.AddHostedService<SimulatorWorker>();

var app = builder.Build();

app.MapPrometheusScrapingEndpoint();

try
{
    app.Run();
}
finally
{
    Log.CloseAndFlush();
}
