using System.Collections.Concurrent;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Core.Correlator;

/// <summary>
/// In-memory implementation of <see cref="IRequestReplyCorrelator"/> that manages
/// the lifecycle of pending async request/reply operations on a single mediator instance.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Storage:</strong> a <see cref="ConcurrentDictionary{TKey,TValue}"/> keyed
/// by normalised (lowercase) UETR string. Ordinal comparison is used because UETRs
/// are hex characters and hyphens — no culture-sensitive rules apply.
/// </para>
/// <para>
/// <strong>Leak prevention:</strong> every code path through <see cref="RegisterAsync"/>
/// removes the dictionary entry and disposes the <see cref="PendingRequest"/> in a
/// <c>finally</c> block. The <c>TryRemove(KeyValuePair&lt;K,V&gt;)</c> overload is
/// used so that a racing re-registration of the same UETR (possible after a very fast
/// timeout) cannot accidentally remove the new entry.
/// </para>
/// <para>
/// <strong>Concurrent completion race:</strong> if two threads call
/// <see cref="TryComplete"/> for the same UETR simultaneously (e.g. a duplicate
/// capture), only one <c>TrySetResult</c> succeeds — the other is a silent no-op.
/// No exception is thrown, no lock is required.
/// </para>
/// </remarks>
public sealed class RequestReplyCorrelator : IRequestReplyCorrelator
{
    private readonly ConcurrentDictionary<string, PendingRequest> _pending =
        new(StringComparer.Ordinal);

    /// <inheritdoc/>
    /// <remarks>
    /// Creates a <see cref="PendingRequest"/> with a linked
    /// <see cref="CancellationTokenSource"/> that fires on whichever comes first:
    /// <paramref name="timeout"/> expiry or <paramref name="cancellationToken"/>
    /// cancellation. The entry is removed from the dictionary in a <c>finally</c>
    /// block regardless of outcome.
    /// </remarks>
    public async Task<CapturedReply> RegisterAsync(
        string uetr, TimeSpan timeout, CancellationToken cancellationToken = default)
    {
        var pending = new PendingRequest(timeout, cancellationToken);

        if (!_pending.TryAdd(uetr, pending))
        {
            pending.Dispose();
            throw new InvalidOperationException($"A request with UETR '{uetr}' is already pending.");
        }

        try
        {
            return await pending.Tcs.Task.ConfigureAwait(false);
        }
        finally
        {
            // Use the KVP overload: removes only if the value still matches this
            // specific PendingRequest, guarding against a same-UETR re-registration
            // racing before this finally block executes.
            _pending.TryRemove(new KeyValuePair<string, PendingRequest>(uetr, pending));
            pending.Dispose();
        }
    }

    /// <inheritdoc/>
    /// <remarks>
    /// <see cref="TaskCompletionSource{T}.TrySetResult"/> is used (never
    /// <c>SetResult</c>) so that a concurrent timeout or cancellation racing
    /// this call is a silent no-op rather than an exception.
    /// </remarks>
    public bool TryComplete(string uetr, CapturedReply reply)
    {
        if (_pending.TryGetValue(uetr, out var pending))
            return pending.Tcs.TrySetResult(reply);
        return false;
    }

    /// <inheritdoc/>
    public int PendingCount => _pending.Count;
}
