using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace Mediator.Infrastructure.Backplane;

public sealed partial class RedisCompletionBackplane : ICompletionBackplane
{
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly ISubscriber _subscriber;
    private readonly RedisChannel _channel;
    private readonly ILogger<RedisCompletionBackplane> _logger;
    private volatile Func<CompletionMessage, Task>? _handler;

    public bool IsReady => _multiplexer.IsConnected;

    public RedisCompletionBackplane(IConnectionMultiplexer redis, string channel, ILogger<RedisCompletionBackplane> logger)
    {
        _multiplexer = redis;
        _subscriber = redis.GetSubscriber();
        _channel = RedisChannel.Literal(channel);
        _logger = logger;
    }

    public async Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken cancellationToken = default)
    {
        _handler = handler;
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await _subscriber.SubscribeAsync(_channel, OnMessage).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                LogSubscribeFailed(_logger, ex);
                await Task.Delay(2000, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    public async ValueTask PublishCompletionAsync(CompletionMessage message, CancellationToken cancellationToken = default)
    {
        int size = 44 + message.Payload.Length;
        byte[] buffer = ArrayPool<byte>.Shared.Rent(size);
        try
        {
            Encoding.ASCII.GetBytes(message.Uetr, buffer.AsSpan(0, 36));
            BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(36, 8), message.CapturedUtcTicks);
            message.Payload.Span.CopyTo(buffer.AsSpan(44));
            ReadOnlyMemory<byte> data = buffer.AsMemory(0, size);
            await _subscriber.PublishAsync(_channel, data).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _subscriber.UnsubscribeAsync(_channel).ConfigureAwait(false);
    }

    private void OnMessage(RedisChannel channel, RedisValue value)
    {
        if (value.IsNull) return;
        byte[]? bytes = (byte[]?)value;
        if (bytes is null || bytes.Length < 44) return;
        var msg = Deserialize(bytes);
        var h = _handler;
        if (h is null) return;
        try
        {
            var task = h(msg);
            if (!task.IsCompletedSuccessfully)
                task.ContinueWith(
                    static (t, state) => LogHandlerFault((ILogger)state!, t.Exception!),
                    _logger,
                    TaskContinuationOptions.OnlyOnFaulted);
        }
        catch (Exception ex)
        {
            LogHandlerFault(_logger, ex);
        }
    }

    private static CompletionMessage Deserialize(byte[] bytes)
    {
        var uetr = Encoding.ASCII.GetString(bytes, 0, 36);
        var ticks = BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(36, 8));
        return new CompletionMessage(uetr, new ReadOnlyMemory<byte>(bytes, 44, bytes.Length - 44), ticks);
    }

    [LoggerMessage(Level = LogLevel.Warning, Message = "Backplane subscribe failed, retrying")]
    private static partial void LogSubscribeFailed(ILogger logger, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "Backplane completion handler faulted")]
    private static partial void LogHandlerFault(ILogger logger, Exception ex);
}
