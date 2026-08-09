using Mediator.Core.Abstractions;
using Mediator.Core.Domain;

namespace Mediator.Core.Backplane;

/// <summary>
/// In-process implementation of <see cref="ICompletionBackplane"/> for single-instance
/// deployments and all test scenarios that must run without an external Redis dependency.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Mechanism:</strong> <see cref="SubscribeAsync"/> stores a single handler
/// delegate; <see cref="PublishCompletionAsync"/> invokes it directly on the calling
/// thread. There is no channel, queue, or network hop — completion is synchronous
/// from the perspective of the publish caller.
/// </para>
/// <para>
/// <strong>Thread safety:</strong> the handler field is <see langword="volatile"/> so
/// that a write from <see cref="SubscribeAsync"/> on one thread is immediately visible
/// to a concurrent <see cref="PublishCompletionAsync"/> on another. The handler is
/// snapshotted into a local variable before the null check to avoid a TOCTOU race
/// between the check and the invocation.
/// </para>
/// <para>
/// <strong>Swappability:</strong> this class is a structural 1-to-1 substitute for
/// <c>RedisCompletionBackplane</c>. Switching between them requires only a config
/// change; no application code changes.
/// </para>
/// </remarks>
public sealed class InProcessCompletionBackplane : ICompletionBackplane
{
    /// <summary>
    /// The single registered completion handler. <see langword="volatile"/> to ensure
    /// cross-thread visibility without a lock.
    /// </summary>
    private volatile Func<CompletionMessage, Task>? _handler;

    /// <summary>
    /// Registers <paramref name="handler"/> as the completion callback. A subsequent
    /// call replaces the previous handler. Returns immediately as no I/O is required.
    /// </summary>
    /// <param name="handler">
    /// The delegate to invoke on each published <see cref="CompletionMessage"/>.
    /// Typically wires the backplane to <see cref="IRequestReplyCorrelator.TryComplete"/>.
    /// </param>
    /// <param name="cancellationToken">Not used by this implementation.</param>
    public Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken cancellationToken = default)
    {
        _handler = handler;
        return Task.CompletedTask;
    }

    /// <summary>
    /// Invokes the registered handler synchronously with <paramref name="message"/>.
    /// If no handler is registered the call is a no-op.
    /// </summary>
    /// <param name="message">The completion signal to deliver.</param>
    /// <param name="cancellationToken">Not used by this implementation.</param>
    public async ValueTask PublishCompletionAsync(CompletionMessage message, CancellationToken cancellationToken = default)
    {
        // Snapshot to local to avoid TOCTOU between null-check and invocation.
        var handler = _handler;
        if (handler is not null)
            await handler(message).ConfigureAwait(false);
    }

    /// <summary>
    /// No resources to release for the in-process implementation.
    /// </summary>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
