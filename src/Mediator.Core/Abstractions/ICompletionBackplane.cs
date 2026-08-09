using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

/// <summary>
/// Relays completion signals between mediator instances so that a reply captured
/// by any instance can complete a pending request on the instance that originally
/// received the HTTP request.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Why this is needed:</strong> the vendor product emits all replies to a
/// single shared capture queue. Multiple mediator instances act as competing
/// consumers, so the instance that captures a reply may not be the instance that
/// registered the pending <c>TaskCompletionSource</c>. The backplane broadcasts
/// the completion signal to every instance; each instance then checks its own
/// in-memory dictionary and completes the TCS only if the UETR is local.
/// </para>
/// <para>
/// <strong>Supported implementations:</strong>
/// <list type="bullet">
///   <item><description>
///     <c>InProcessCompletionBackplane</c> — single-instance, no external dependency.
///     Used for unit tests, integration tests, and CI.
///   </description></item>
///   <item><description>
///     <c>RedisCompletionBackplane</c> — Redis Pub/Sub broadcast channel for
///     active-active scale-out across multiple pods.
///   </description></item>
/// </list>
/// </para>
/// <para>
/// <strong>Threading:</strong> <see cref="PublishCompletionAsync"/> is called from
/// the capture-consumer thread. Implementations must do minimal work and must not
/// block. The registered handler is invoked on the same thread and must also be
/// non-blocking.
/// </para>
/// </remarks>
public interface ICompletionBackplane : IAsyncDisposable
{
    /// <summary>
    /// Broadcasts a completion signal carrying the UETR and captured payload to all
    /// subscribed mediator instances.
    /// </summary>
    /// <param name="message">
    /// The completion data: UETR, full MX payload, and capture timestamp.
    /// </param>
    /// <param name="cancellationToken">Propagates cancellation of the publish operation.</param>
    ValueTask PublishCompletionAsync(CompletionMessage message, CancellationToken cancellationToken = default);

    /// <summary>
    /// Registers <paramref name="handler"/> to be invoked whenever a completion
    /// signal is received. Returns once the subscription is established.
    /// </summary>
    /// <param name="handler">
    /// Callback invoked on each received <see cref="CompletionMessage"/>. The handler
    /// should look up the UETR in the local pending dictionary and, if found, call
    /// <see cref="IRequestReplyCorrelator.TryComplete"/>. It must not block.
    /// </param>
    /// <param name="cancellationToken">
    /// Signals that the subscription should be torn down (e.g. during shutdown).
    /// </param>
    Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken cancellationToken = default);
}
