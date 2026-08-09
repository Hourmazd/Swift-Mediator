namespace Mediator.Api.Services;

public sealed class ShutdownSignal
{
    private volatile bool _isShuttingDown;
    public bool IsShuttingDown => _isShuttingDown;
    public void TriggerShutdown() => _isShuttingDown = true;
}
