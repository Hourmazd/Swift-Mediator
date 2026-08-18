using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface IRequestReplyCorrelator
{
    Task<CapturedReply> RegisterAsync(string key, TimeSpan timeout, CancellationToken cancellationToken = default);

    bool TryComplete(string key, CapturedReply reply);

    int PendingCount { get; }
}
