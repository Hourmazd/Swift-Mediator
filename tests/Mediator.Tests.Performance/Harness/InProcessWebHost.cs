using Mediator.Core.Abstractions;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Mediator.Tests.Performance.Harness;

internal static class InProcessWebHost
{
    internal static WebApplicationFactory<Program> Create(
        IMessageBus? bus = null,
        ICompletionBackplane? backplane = null)
    {
        return new WebApplicationFactory<Program>().WithWebHostBuilder(b =>
            b.ConfigureServices(services =>
            {
                if (bus is not null)
                    services.Replace(ServiceDescriptor.Singleton<IMessageBus>(bus));
                if (backplane is not null)
                    services.Replace(ServiceDescriptor.Singleton<ICompletionBackplane>(backplane));
            }));
    }
}
