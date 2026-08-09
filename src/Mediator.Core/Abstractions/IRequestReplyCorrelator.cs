using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

public interface IRequestReplyCorrelator
{
    Task<CapturedReply> RegisterAsync(string uetr, TimeSpan timeout, CancellationToken cancellationToken = default);

    bool TryComplete(string uetr, CapturedReply reply);

    int PendingCount { get; }
}
