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
    private readonly string _mtInjectQueueName;
    private readonly string _mxInjectQueueName;
    private readonly IReadOnlyList<string> _captureQueues;
    private readonly int _captureSessionCount;
    private readonly int _injectPoolSize;
    private readonly int _captureWaitIntervalMs;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<IbmMqMessageBus> _logger;

    // When both inject queues are the same string we use a single pool to avoid doubling
    // connections. When they differ we maintain two independent pools, one per format.
    private readonly bool _usedForInject;
    private readonly bool _sharedInjectQueue;
    private readonly Channel<MQInjectSlot> _mtInjectPool;
    private readonly Channel<MQInjectSlot> _mxInjectPool;
    private int _activeMtSlotCount; // Interlocked
    private int _activeMxSlotCount; // Interlocked (unused when _sharedInjectQueue)

    private readonly List<Thread> _pollThreads = [];
    private readonly CancellationTokenSource _cts = new();
    private int _disposed;

    public IReadOnlyList<string> InjectDestinations =>
        !_usedForInject ? [] :
        _mtInjectQueueName == _mxInjectQueueName
            ? [_mtInjectQueueName]
            : [_mtInjectQueueName, _mxInjectQueueName];

    public IReadOnlyList<string> CaptureDestinations => _captureQueues;

    public bool IsReady =>
        !_usedForInject || (
            _sharedInjectQueue
                ? Volatile.Read(ref _activeMtSlotCount) > 0
                : Volatile.Read(ref _activeMtSlotCount) > 0 && Volatile.Read(ref _activeMxSlotCount) > 0);

    public IbmMqMessageBus(
        string host, int port, string channel, string queueManager,
        string userId, string password,
        string mtInjectQueue, string mxInjectQueue,
        IReadOnlyList<string> captureQueues,
        int captureSessionCount, int injectPoolSize, int captureWaitIntervalMs,
        bool usedForInject,
        MediatorMetrics metrics, ILogger<IbmMqMessageBus> logger)
    {
        _host = host;
        _port = port;
        _channel = channel;
        _queueManagerName = queueManager;
        _userId = userId;
        _password = password;
        _mtInjectQueueName = mtInjectQueue;
        _mxInjectQueueName = mxInjectQueue;
        _captureQueues = captureQueues;
        _captureSessionCount = captureSessionCount;
        _injectPoolSize = injectPoolSize;
        _captureWaitIntervalMs = captureWaitIntervalMs;
        _usedForInject = usedForInject;
        _metrics = metrics;
        _logger = logger;
        _sharedInjectQueue = mtInjectQueue == mxInjectQueue;
        _mtInjectPool = Channel.CreateBounded<MQInjectSlot>(Math.Max(1, injectPoolSize));
        _mxInjectPool = Channel.CreateBounded<MQInjectSlot>(Math.Max(1, injectPoolSize));
    }

    public Task InitializeAsync(CancellationToken cancellationToken)
    {
        if (!_usedForInject)
            return Task.CompletedTask;

        for (int i = 0; i < _injectPoolSize; i++)
        {
            var mtSlot = TryCreateInjectSlot(_mtInjectQueueName);
            if (mtSlot is not null)
            {
                _mtInjectPool.Writer.TryWrite(mtSlot);
                Interlocked.Increment(ref _activeMtSlotCount);
            }

            if (!_sharedInjectQueue)
            {
                var mxSlot = TryCreateInjectSlot(_mxInjectQueueName);
                if (mxSlot is not null)
                {
                    _mxInjectPool.Writer.TryWrite(mxSlot);
                    Interlocked.Increment(ref _activeMxSlotCount);
                }
            }
        }
        return Task.CompletedTask;
    }

    private MQInjectSlot? TryCreateInjectSlot(string queueName)
    {
        try
        {
            var qm = new MQQueueManager(_queueManagerName, BuildProps());
            var q = qm.AccessQueue(queueName, MQC.MQOO_OUTPUT | MQC.MQOO_FAIL_IF_QUIESCING);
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
        if (!_usedForInject)
            throw new InvalidOperationException("IBM MQ bus is not configured for inject.");

        var isMt = _sharedInjectQueue || message.Format == MessageFormat.Mt;
        var pool = isMt ? _mtInjectPool : _mxInjectPool;
        var queueName = isMt ? _mtInjectQueueName : _mxInjectQueueName;

        // Borrow an exclusive slot from the format-specific pool. Each slot has its own TCP
        // channel so this Put never contends with any capture-side Get or the other pool.
        var slot = await pool.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);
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
            InfrastructureLog.IbmMqPublished(_logger, queueName, body.Length);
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
                if (isMt)
                {
                    Interlocked.Decrement(ref _activeMtSlotCount);
                    _ = Task.Run(() => ReplenishMtInjectSlot(slot), CancellationToken.None);
                }
                else
                {
                    Interlocked.Decrement(ref _activeMxSlotCount);
                    _ = Task.Run(() => ReplenishMxInjectSlot(slot), CancellationToken.None);
                }
            }
            else
            {
                pool.Writer.TryWrite(slot);
            }
        }
    }

    private void ReplenishMtInjectSlot(MQInjectSlot broken)
    {
        try { broken.Queue.Close(); } catch { }
        try { broken.Qm.Disconnect(); } catch { }

        while (!_cts.Token.IsCancellationRequested)
        {
            Thread.Sleep(2_000);
            var slot = TryCreateInjectSlot(_mtInjectQueueName);
            if (slot is null) continue;

            if (_mtInjectPool.Writer.TryWrite(slot))
            {
                Interlocked.Increment(ref _activeMtSlotCount);
                _metrics.BusReconnects.Add(1);
                InfrastructureLog.IbmMqConnectionRecovered(_logger);
            }
            else
            {
                try { slot.Queue.Close(); } catch { }
                try { slot.Qm.Disconnect(); } catch { }
            }
            return;
        }
    }

    private void ReplenishMxInjectSlot(MQInjectSlot broken)
    {
        try { broken.Queue.Close(); } catch { }
        try { broken.Qm.Disconnect(); } catch { }

        while (!_cts.Token.IsCancellationRequested)
        {
            Thread.Sleep(2_000);
            var slot = TryCreateInjectSlot(_mxInjectQueueName);
            if (slot is null) continue;

            if (_mxInjectPool.Writer.TryWrite(slot))
            {
                Interlocked.Increment(ref _activeMxSlotCount);
                _metrics.BusReconnects.Add(1);
                InfrastructureLog.IbmMqConnectionRecovered(_logger);
            }
            else
            {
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
                var t = new Thread(() => PollSync(queueName, sessionIndex, relay.Writer, cancellationToken))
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
    private void PollSync(string queueName, int sessionId, ChannelWriter<ReadOnlyMemory<byte>> writer, CancellationToken ct)
    {
        var gmo = new MQGetMessageOptions
        {
            Options      = MQC.MQGMO_WAIT | MQC.MQGMO_FAIL_IF_QUIESCING | MQC.MQGMO_NO_SYNCPOINT,
            WaitInterval = _captureWaitIntervalMs,
        };

        int reconnectCount = 0;

        while (!ct.IsCancellationRequested)
        {
            MQQueueManager? qm = null;
            MQQueue? queue = null;
            var sessionStart = DateTime.UtcNow;
            int msgCount = 0;
            string lastWarnMsgId = string.Empty;
            int poisonCount = 0;
            try
            {
                qm    = new MQQueueManager(_queueManagerName, BuildProps());
                queue = qm.AccessQueue(queueName, MQC.MQOO_INPUT_SHARED | MQC.MQOO_FAIL_IF_QUIESCING);
                InfrastructureLog.IbmMqPollSessionUp(_logger, queueName, _queueManagerName, _channel, sessionId, reconnectCount);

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
                    catch (MQException e) when (e.CompletionCode == MQC.MQCC_WARNING)
                    {
                        // Connection is healthy — MQ returned a warning, not a failure.
                        // Guard against the same message looping if the Get did not consume it.
                        var thisMsgId = Convert.ToHexString(msg.MessageId);
                        if (thisMsgId != lastWarnMsgId) { lastWarnMsgId = thisMsgId; poisonCount = 0; }
                        poisonCount++;
                        if (poisonCount >= 3)
                            InfrastructureLog.IbmMqPoisonMessageSkipped(_logger, queueName, thisMsgId, poisonCount, e.ReasonCode, ReasonName(e.ReasonCode));
                        else
                            InfrastructureLog.IbmMqConversionWarning(_logger, queueName, e.ReasonCode, ReasonName(e.ReasonCode));
                        continue;
                    }

                    if (msg.MessageLength == 0) continue;

                    var mqFormat = msg.Format?.TrimEnd() ?? string.Empty;
                    var data = new byte[msg.MessageLength];
                    msg.ReadFully(ref data);
                    msgCount++;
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
            catch (MQException mqe) when (!ct.IsCancellationRequested)
            {
                var uptimeSec = (int)(DateTime.UtcNow - sessionStart).TotalSeconds;
                InfrastructureLog.IbmMqPollSessionLost(
                    _logger, queueName, _queueManagerName, _channel, sessionId,
                    mqe.ReasonCode, ReasonName(mqe.ReasonCode), mqe.CompletionCode,
                    uptimeSec, msgCount, reconnectCount);
                reconnectCount++;
                Thread.Sleep(2_000);
            }
            finally
            {
                try { queue?.Close(); } catch { }
                try { qm?.Disconnect(); } catch { }
            }
        }
    }

    private static string ReasonName(int code) => code switch
    {
        2009 => "CONNECTION_BROKEN",
        2016 => "GET_INHIBITED",
        2033 => "NO_MSG_AVAILABLE",
        2035 => "NOT_AUTHORIZED",
        2059 => "Q_MGR_NOT_AVAILABLE",
        2079 => "TRUNCATED_MSG_ACCEPTED",
        2110 => "FORMAT_ERROR",
        2119 => "NOT_CONVERTED",
        2161 => "Q_MGR_QUIESCING",
        2537 => "CHANNEL_NOT_AVAILABLE",
        _    => $"MQRC_{code}",
    };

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

        await _cts.CancelAsync().ConfigureAwait(false);

        foreach (var t in _pollThreads)
            t.Join(TimeSpan.FromMilliseconds(_captureWaitIntervalMs + 5_000));

        _mtInjectPool.Writer.TryComplete();
        while (_mtInjectPool.Reader.TryRead(out var slot))
        {
            try { slot.Queue.Close(); } catch { }
            try { slot.Qm.Disconnect(); } catch { }
        }

        _mxInjectPool.Writer.TryComplete();
        while (_mxInjectPool.Reader.TryRead(out var slot))
        {
            try { slot.Queue.Close(); } catch { }
            try { slot.Qm.Disconnect(); } catch { }
        }

        _cts.Dispose();
    }

    private sealed record MQInjectSlot(MQQueueManager Qm, MQQueue Queue);
}
