using Serilog;
using SwiftMessagingHubSimulator;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddSerilog((_, lc) => lc
    .ReadFrom.Configuration(builder.Configuration)
    .Enrich.FromLogContext());

builder.Services.AddOptions<SimulatorOptions>()
    .BindConfiguration(SimulatorOptions.Section)
    .ValidateDataAnnotations()
    .ValidateOnStart();

builder.Services.AddHostedService<SimulatorWorker>();

builder.Build().Run();
