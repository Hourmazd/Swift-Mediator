using System.Buffers.Binary;
using System.Text;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using StackExchange.Redis;

namespace Mediator.Infrastructure.Backplane;

public sealed class RedisCompletionBackplane : ICompletionBackplane
{
    private readonly IConnectionMultiplexer _multiplexer;
    private readonly ISubscriber _subscriber;
    private readonly RedisChannel _channel;
    private volatile Func<CompletionMessage, Task>? _handler;

    public bool IsReady => _multiplexer.IsConnected;

    public RedisCompletionBackplane(IConnectionMultiplexer redis, string channel = "mediator:completions")
    {
        _multiplexer = redis;
        _subscriber = redis.GetSubscriber();
        _channel = RedisChannel.Literal(channel);
    }

    public async Task SubscribeAsync(Func<CompletionMessage, Task> handler, CancellationToken cancellationToken = default)
    {
        _handler = handler;
        await _subscriber.SubscribeAsync(_channel, OnMessage).ConfigureAwait(false);
    }

    public async ValueTask PublishCompletionAsync(CompletionMessage message, CancellationToken cancellationToken = default)
    {
        await _subscriber.PublishAsync(_channel, Serialize(message)).ConfigureAwait(false);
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
        _ = h(msg);
    }

    private static byte[] Serialize(CompletionMessage msg)
    {
        var payload = msg.Payload.Span;
        var buffer = new byte[36 + 8 + payload.Length];
        Encoding.ASCII.GetBytes(msg.Uetr, buffer.AsSpan(0, 36));
        BinaryPrimitives.WriteInt64LittleEndian(buffer.AsSpan(36, 8), msg.CapturedUtcTicks);
        payload.CopyTo(buffer.AsSpan(44));
        return buffer;
    }

    private static CompletionMessage Deserialize(byte[] bytes)
    {
        var uetr = Encoding.ASCII.GetString(bytes, 0, 36);
        var ticks = BinaryPrimitives.ReadInt64LittleEndian(bytes.AsSpan(36, 8));
        return new CompletionMessage(uetr, new ReadOnlyMemory<byte>(bytes, 44, bytes.Length - 44), ticks);
    }
}
