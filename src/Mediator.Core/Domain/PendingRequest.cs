namespace Mediator.Core.Domain;

/// <summary>
/// Holds the in-flight state for a single pending async request/reply operation.
/// One instance is created per <see cref="Correlator.RequestReplyCorrelator.RegisterAsync"/> call
/// and lives until the request completes, times out, or is cancelled.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Threading model:</strong> <see cref="Tcs"/> is always created with
/// <see cref="TaskCreationOptions.RunContinuationsAsynchronously"/> so that the HTTP
/// handler continuation is never executed inline on the capture-consumer or
/// backplane-subscriber thread. Violating this would stall message processing.
/// </para>
/// <para>
/// <strong>Timeout &amp; cancellation:</strong> A linked <see cref="CancellationTokenSource"/>
/// covers both the per-request timeout and the caller's <see cref="CancellationToken"/>
/// (e.g. HTTP client disconnect). Whichever fires first calls
/// <see cref="TaskCompletionSource{T}.TrySetCanceled()"/> on the <see cref="Tcs"/>.
/// </para>
/// <para>
/// <strong>Ownership:</strong> The <see cref="RequestReplyCorrelator"/> that creates
/// this object is the sole owner and must call <see cref="Dispose"/> exactly once,
/// in a <c>finally</c> block, regardless of outcome.
/// </para>
/// </remarks>
internal sealed class PendingRequest : IDisposable
{
    private readonly CancellationTokenSource _cts;
    private readonly CancellationTokenRegistration _registration;

    /// <summary>
    /// The <see cref="TaskCompletionSource{T}"/> whose <see cref="TaskCompletionSource{T}.Task"/>
    /// the HTTP handler awaits. Completed by <see cref="Correlator.RequestReplyCorrelator.TryComplete"/>
    /// or cancelled by the timeout / caller CT.
    /// </summary>
    public TaskCompletionSource<CapturedReply> Tcs { get; } =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>
    /// Initialises the pending request, arming both the timeout and the caller
    /// cancellation token so that whichever fires first cancels <see cref="Tcs"/>.
    /// </summary>
    /// <param name="timeout">Maximum time to wait for the correlated reply.</param>
    /// <param name="callerToken">
    /// The HTTP request's <see cref="CancellationToken"/>; cancelled on client disconnect.
    /// </param>
    public PendingRequest(TimeSpan timeout, CancellationToken callerToken)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(callerToken);
        _cts.CancelAfter(timeout);

        // UnsafeRegister avoids flowing ExecutionContext — the callback only calls
        // TrySetCanceled, which needs no ambient context.
        _registration = _cts.Token.UnsafeRegister(
            static (state, token) => ((TaskCompletionSource<CapturedReply>)state!).TrySetCanceled(token),
            Tcs);
    }

    /// <summary>
    /// Releases the <see cref="CancellationTokenRegistration"/> and the underlying
    /// <see cref="CancellationTokenSource"/>. Safe to call after the CTS has already
    /// been triggered; idempotent disposal of both resources is guaranteed by the BCL.
    /// </summary>
    public void Dispose()
    {
        _registration.Dispose();
        _cts.Dispose();
    }
}
