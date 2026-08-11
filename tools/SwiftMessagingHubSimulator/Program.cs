using Serilog;
using SwiftMessagingHubSimulator;

var builder = Host.CreateApplicationBuilder(args);

Log.Logger = new LoggerConfiguration()
    .ReadFrom.Configuration(builder.Configuration)
    .Enrich.FromLogContext()
    .CreateLogger();

builder.Services.AddSerilog(Log.Logger, dispose: true);

builder.Services.AddOptions<SimulatorOptions>()
    .BindConfiguration(SimulatorOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddHostedService<SimulatorWorker>();

try
{
    builder.Build().Run();
}
finally
{
    Log.CloseAndFlush();
}
