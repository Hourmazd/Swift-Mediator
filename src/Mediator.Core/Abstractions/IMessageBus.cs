using Mediator.Core.Domain;

namespace Mediator.Core.Abstractions;

/// <summary>
/// Abstraction over the underlying message broker, providing both publish (inject)
/// and consume (capture) capabilities without leaking broker-specific types into
/// the domain or API layers.
/// </summary>
/// <remarks>
/// <para>
/// <strong>Supported implementations:</strong>
/// <list type="bullet">
///   <item><description>
///     <c>InMemoryMessageBus</c> — in-process stub used by unit and integration tests,
///     and for CI runs that must succeed without an external broker.
///   </description></item>
///   <item><description>
///     <c>RabbitMqMessageBus</c> — RabbitMQ adapter for development and CI environments.
///   </description></item>
///   <item><description>
///     <c>IbmMqMessageBus</c> — IBM MQ (XMS) adapter for production.
///   </description></item>
/// </list>
/// </para>
/// <para>
/// <strong>Connection lifecycle:</strong> implementations must use long-lived, pooled
/// connections. A connection must never be opened or closed per request.
/// </para>
/// <para>
/// <strong>Threading:</strong> <see cref="PublishAsync"/> and
/// <see cref="StartCaptureConsumerAsync"/> must be non-blocking and fully async.
/// No <c>.Result</c>, <c>.Wait()</c>, or sync-over-async is permitted.
/// </para>
/// </remarks>
public interface IMessageBus : IAsyncDisposable
{
    /// <summary>
    /// The broker destination (queue or topic name) to which inject messages are published.
    /// Used by health checks to verify connectivity.
    /// </summary>
    string InjectDestination { get; }

    /// <summary>
    /// The broker destination from which the capture consumer reads vendor replies.
    /// Shared across all mediator instances (competing consumers).
    /// </summary>
    string CaptureDestination { get; }

    /// <summary>
    /// Publishes <paramref name="message"/> to <see cref="InjectDestination"/> asynchronously.
    /// </summary>
    /// <param name="message">The raw message and its wire format.</param>
    /// <param name="cancellationToken">Propagates cancellation of the publish operation.</param>
    /// <exception cref="InvalidOperationException">
    /// Thrown when the bus is not connected and auto-reconnect has failed.
    /// </exception>
    ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default);

    /// <summary>
    /// Starts a long-lived consumer on <see cref="CaptureDestination"/> that invokes
    /// <paramref name="handler"/> for each received message. The returned
    /// <see cref="Task"/> completes only when the consumer stops (e.g. on
    /// <paramref name="cancellationToken"/> cancellation or a fatal broker error).
    /// </summary>
    /// <param name="handler">
    /// Async callback invoked for each captured message. Implementations must do
    /// minimal work here — extract UETR, publish to backplane — and never block.
    /// </param>
    /// <param name="cancellationToken">Signals the consumer to stop gracefully.</param>
    Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default);
}
