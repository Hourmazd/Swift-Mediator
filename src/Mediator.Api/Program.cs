var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();
app.Run();

// Required for WebApplicationFactory in Mediator.Tests.Integration
public partial class Program { }
