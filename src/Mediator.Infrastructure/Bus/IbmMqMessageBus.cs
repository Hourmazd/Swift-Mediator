using System.Collections;
using System.Threading.Channels;
using IBM.WMQ;
using Mediator.Core.Abstractions;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Mediator.Core.Observability;
using Mediator.Infrastructure.Observability;
using Microsoft.Extensions.Logging;

namespace Mediator.Infrastructure.Bus;

public sealed class IbmMqMessageBus : IMessageBus
{
    private readonly string _host;
    private readonly int _port;
    private readonly string _channel;
    private readonly string _queueManagerName;
    private readonly string _userId;
    private readonly string _password;
    private readonly string _injectQueueName;
    private readonly IReadOnlyList<string> _captureQueues;
    private readonly int _captureSessionCount;
    private readonly int _injectPoolSize;
    private readonly int _captureWaitIntervalMs;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<IbmMqMessageBus> _logger;

    // Each slot owns its own MQQueueManager + MQQueue — never shared across callers.
    private readonly Channel<MQInjectSlot> _injectPool;
    private int _activeSlotCount; // Interlocked — drives IsReady

    private readonly List<Thread> _pollThreads = [];
    private readonly CancellationTokenSource _cts = new();
    private int _disposed;

    public string InjectDestination => _injectQueueName;
    public IReadOnlyList<string> CaptureDestinations => _captureQueues;
    public bool IsReady => Volatile.Read(ref _activeSlotCount) > 0;

    public IbmMqMessageBus(
        string host, int port, string channel, string queueManager,
        string userId, string password,
        string injectQueue, IReadOnlyList<string> captureQueues,
        int captureSessionCount, int injectPoolSize, int captureWaitIntervalMs,
        MediatorMetrics metrics, ILogger<IbmMqMessageBus> logger)
    {
        _host = host;
        _port = port;
        _channel = channel;
        _queueManagerName = queueManager;
        _userId = userId;
        _password = password;
        _injectQueueName = injectQueue;
        _captureQueues = captureQueues;
        _captureSessionCount = captureSessionCount;
        _injectPoolSize = injectPoolSize;
        _captureWaitIntervalMs = captureWaitIntervalMs;
        _metrics = metrics;
        _logger = logger;
        _injectPool = Channel.CreateBounded<MQInjectSlot>(injectPoolSize);
    }

    public Task InitializeAsync(CancellationToken cancellationToken)
    {
        for (int i = 0; i < _injectPoolSize; i++)
        {
            var slot = TryCreateInjectSlot();
            if (slot is not null)
            {
                _injectPool.Writer.TryWrite(slot);
                Interlocked.Increment(ref _activeSlotCount);
            }
        }
        return Task.CompletedTask;
    }

    private MQInjectSlot? TryCreateInjectSlot()
    {
        try
        {
            var qm = new MQQueueManager(_queueManagerName, BuildProps());
            var q = qm.AccessQueue(_injectQueueName, MQC.MQOO_OUTPUT | MQC.MQOO_FAIL_IF_QUIESCING);
            return new MQInjectSlot(qm, q);
        }
        catch (MQException ex)
        {
            InfrastructureLog.IbmMqConnectionFailed(_logger, ex);
            return null;
        }
    }

    public async ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default)
    {
        // Borrow an exclusive slot from the pool. Each slot has its own TCP channel so this
        // Put never contends with any capture-side Get on another connection.
        var slot = await _injectPool.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
        bool faulted = false;
        try
        {
            var body = message.Body.ToArray();
            var mqMsg = new MQMessage { Format = MQC.MQFMT_STRING };
            mqMsg.Write(body, 0, body.Length);
            var pmo = new MQPutMessageOptions
            {
                Options = MQC.MQPMO_NO_SYNCPOINT | MQC.MQPMO_FAIL_IF_QUIESCING,
            };
            slot.Queue.Put(mqMsg, pmo);
            InfrastructureLog.IbmMqPublished(_logger, _injectQueueName, body.Length);
        }
        catch
        {
            faulted = true;
            throw;
        }
        finally
        {
            if (faulted)
            {
                Interlocked.Decrement(ref _activeSlotCount);
                _ = Task.Run(() => ReplenishInjectSlot(slot), CancellationToken.None);
            }
            else
            {
                _injectPool.Writer.TryWrite(slot);
            }
        }
    }

    private void ReplenishInjectSlot(MQInjectSlot broken)
    {
        try { broken.Queue.Close(); } catch { }
        try { broken.Qm.Disconnect(); } catch { }

        while (!_cts.Token.IsCancellationRequested)
        {
            Thread.Sleep(2_000);
            var slot = TryCreateInjectSlot();
            if (slot is null) continue;

            if (_injectPool.Writer.TryWrite(slot))
            {
                Interlocked.Increment(ref _activeSlotCount);
                _metrics.BusReconnects.Add(1);
                InfrastructureLog.IbmMqConnectionRecovered(_logger);
            }
            else
            {
                // Pool was completed during disposal — discard the fresh slot cleanly.
                try { slot.Queue.Close(); } catch { }
                try { slot.Qm.Disconnect(); } catch { }
            }
            return;
        }
    }

    public async Task StartCaptureConsumerAsync(
        Func<BusMessage, CancellationToken, Task> handler,
        CancellationToken cancellationToken = default)
    {
        var relay = Channel.CreateBounded<ReadOnlyMemory<byte>>(
            new BoundedChannelOptions(10_000)
            {
                FullMode = BoundedChannelFullMode.DropWrite,
                SingleReader = true,
                SingleWriter = false,
                AllowSynchronousContinuations = false,
            });

        int total = _captureQueues.Count * _captureSessionCount;

        foreach (var q in _captureQueues)
        {
            for (int i = 0; i < _captureSessionCount; i++)
            {
                var queueName = q;
                var sessionIndex = i;
                var t = new Thread(() => PollSync(queueName, relay.Writer, cancellationToken))
                {
                    IsBackground = true,
                    Name = $"mq-poll-{queueName}-{sessionIndex}",
                };
                _pollThreads.Add(t);
                t.Start();
            }
        }

        InfrastructureLog.IbmMqConsumersStarted(_logger, total, string.Join(", ", _captureQueues));

        try
        {
            await foreach (var body in relay.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                await handler(new BusMessage(body, MessageFormatSniffer.Sniff(body.Span)), cancellationToken)
                    .ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
        finally
        {
            relay.Writer.TryComplete();
        }
    }

    // Runs on a dedicated OS thread (IsBackground=true). Each invocation owns its own
    // MQQueueManager and TCP channel, so its blocking Get never contends with inject or other sessions.
    private void PollSync(string queueName, ChannelWriter<ReadOnlyMemory<byte>> writer, CancellationToken ct)
    {
        var gmo = new MQGetMessageOptions
        {
            Options      = MQC.MQGMO_WAIT | MQC.MQGMO_FAIL_IF_QUIESCING | MQC.MQGMO_NO_SYNCPOINT | MQC.MQGMO_CONVERT,
            WaitInterval = _captureWaitIntervalMs,
        };

        while (!ct.IsCancellationRequested)
        {
            MQQueueManager? qm = null;
            MQQueue? queue = null;
            try
            {
                qm    = new MQQueueManager(_queueManagerName, BuildProps());
                queue = qm.AccessQueue(queueName, MQC.MQOO_INPUT_SHARED | MQC.MQOO_FAIL_IF_QUIESCING);
                InfrastructureLog.IbmMqPollSessionStarted(_logger, queueName);

                while (!ct.IsCancellationRequested)
                {
                    var msg = new MQMessage { CharacterSet = 1208 };
                    try
                    {
                        queue.Get(msg, gmo);
                    }
                    catch (MQException e) when (e.ReasonCode == MQC.MQRC_NO_MSG_AVAILABLE)
                    {
                        continue;
                    }

                    if (msg.MessageLength == 0) continue;

                    var mqFormat = msg.Format?.TrimEnd() ?? string.Empty;
                    var data = new byte[msg.MessageLength];
                    msg.ReadFully(ref data);
                    InfrastructureLog.IbmMqMessageReceived(_logger, mqFormat, queueName);

                    if (_logger.IsEnabled(LogLevel.Debug))
                    {
                        var preview = System.Text.Encoding.UTF8.GetString(data, 0, Math.Min(data.Length, 500));
                        InfrastructureLog.IbmMqMessagePreview(_logger, mqFormat, data.Length, queueName, preview);
                    }

                    if (!writer.TryWrite(data))
                        InfrastructureLog.IbmMqRelayChannelFull(_logger);
                }
            }
            catch (OperationCanceledException) { return; }
            catch (MQException) when (!ct.IsCancellationRequested)
            {
                InfrastructureLog.IbmMqPollSessionLost(_logger, queueName);
                Thread.Sleep(2_000);
            }
            finally
            {
                try { queue?.Close(); } catch { }
                try { qm?.Disconnect(); } catch { }
            }
        }
    }

    private Hashtable BuildProps() => new()
    {
        [MQC.TRANSPORT_PROPERTY] = MQC.TRANSPORT_MQSERIES_MANAGED,
        [MQC.HOST_NAME_PROPERTY] = _host,
        [MQC.PORT_PROPERTY]      = _port,
        [MQC.CHANNEL_PROPERTY]   = _channel,
        [MQC.USER_ID_PROPERTY]   = _userId,
        [MQC.PASSWORD_PROPERTY]  = _password,
    };

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

        // Stops ReplenishInjectSlot background tasks.
        await _cts.CancelAsync().ConfigureAwait(false);

        // Poll threads use the cancellationToken from StartCaptureConsumerAsync (host shutdown token),
        // which is cancelled before IAsyncDisposable singletons are disposed. Join with a timeout
        // that covers the maximum WaitInterval so threads can exit their in-progress Get call.
        foreach (var t in _pollThreads)
            t.Join(TimeSpan.FromMilliseconds(_captureWaitIntervalMs + 5_000));

        _injectPool.Writer.TryComplete();
        while (_injectPool.Reader.TryRead(out var slot))
        {
            try { slot.Queue.Close(); } catch { }
            try { slot.Qm.Disconnect(); } catch { }
        }

        _cts.Dispose();
    }

    private sealed record MQInjectSlot(MQQueueManager Qm, MQQueue Queue);
}
