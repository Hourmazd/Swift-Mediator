using System.Collections.Concurrent;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Core.Correlator;

public sealed class RequestReplyCorrelator : IRequestReplyCorrelator
{
    private readonly ConcurrentDictionary<string, PendingRequest> _pending =
        new(StringComparer.Ordinal);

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
            _pending.TryRemove(new KeyValuePair<string, PendingRequest>(uetr, pending));
            pending.Dispose();
        }
    }

    public bool TryComplete(string uetr, CapturedReply reply)
    {
        if (_pending.TryGetValue(uetr, out var pending))
            return pending.Tcs.TrySetResult(reply);
        return false;
    }

    public int PendingCount => _pending.Count;
}
