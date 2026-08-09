namespace Mediator.Core.Domain;

internal sealed class PendingRequest : IDisposable
{
    private readonly CancellationTokenSource _cts;
    private readonly CancellationTokenRegistration _registration;

    public TaskCompletionSource<CapturedReply> Tcs { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public PendingRequest(TimeSpan timeout, CancellationToken callerToken)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(callerToken);
        _cts.CancelAfter(timeout);

        _registration = _cts.Token.UnsafeRegister(
            static (state, token) => ((TaskCompletionSource<CapturedReply>)state!).TrySetCanceled(token),
            Tcs);
    }

    public void Dispose()
    {
        _registration.Dispose();
        _cts.Dispose();
    }
}
