using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

/// <summary>
/// Manages the in-memory pending-request dictionary and coordinates the async
/// request/reply lifecycle for the mediator's hot path.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Design:</strong> correlation state is stored exclusively in-process in a
/// <see cref="System.Collections.Concurrent.ConcurrentDictionary{TKey,TValue}"/>
/// keyed by normalised UETR. It is never written to Redis, a database, or any
/// external store. The <c>TaskCompletionSource</c> that the HTTP handler awaits
/// always lives on the instance that received the request.
/// </para>
/// <para>
/// <strong>Instance affinity:</strong> when a completion arrives via
/// <see cref="ICompletionBackplane"/>, every instance calls
/// <see cref="TryComplete"/>; only the owning instance will find the UETR in its
/// dictionary. All others return <see langword="false"/> and discard the signal.
/// </para>
/// <para>
/// <strong>Leak prevention:</strong> the pending-dictionary entry is always removed
/// regardless of outcome (success, timeout, cancellation, or error). See
/// <see cref="RegisterAsync"/> for details.
/// </para>
/// </remarks>
public interface IRequestReplyCorrelator
{
    /// <summary>
    /// Registers a pending request for <paramref name="uetr"/>, publishes the inject
    /// message, and asynchronously awaits the correlated reply.
    /// </summary>
    /// <param name="uetr">
    /// Normalised (lowercase) UUID v4 UETR. Must be unique among currently pending
    /// requests on this instance; a duplicate throws <see cref="InvalidOperationException"/>.
    /// </param>
    /// <param name="timeout">
    /// Maximum time to wait for the reply before the task is cancelled with
    /// <see cref="OperationCanceledException"/>.
    /// </param>
    /// <param name="cancellationToken">
    /// Caller's token (e.g. the HTTP request token). Cancellation triggers the same
    /// outcome as a timeout.
    /// </param>
    /// <returns>
    /// A <see cref="Task{T}"/> that resolves with the <see cref="CapturedReply"/>
    /// once the backplane delivers the completion signal, or faults with
    /// <see cref="OperationCanceledException"/> on timeout or caller cancellation.
    /// </returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown synchronously if <paramref name="uetr"/> is already in the pending dictionary.
    /// This indicates a caller bug (duplicate UETR without waiting for the prior result).
    /// </exception>
    Task<CapturedReply> RegisterAsync(string uetr, TimeSpan timeout, CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to complete the pending request identified by <paramref name="uetr"/>
    /// with the supplied <paramref name="reply"/>.
    /// </summary>
    /// <param name="uetr">Normalised UETR to look up in the local dictionary.</param>
    /// <param name="reply">The captured MX reply data to deliver to the awaiting caller.</param>
    /// <returns>
    /// <see langword="true"/> if the UETR was found locally and the
    /// <c>TaskCompletionSource</c> was successfully resolved.
    /// <see langword="false"/> if the UETR is unknown (belongs to another instance)
    /// or if the request has already been resolved (e.g. timeout fired concurrently).
    /// </returns>
    bool TryComplete(string uetr, CapturedReply reply);

    /// <summary>
    /// The number of requests currently awaiting a reply on this instance.
    /// Used by the readiness health check and the <c>429</c> saturation guard.
    /// </summary>
    int PendingCount { get; }
}
