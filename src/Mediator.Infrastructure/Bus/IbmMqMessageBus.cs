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
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<IbmMqMessageBus> _logger;

    private MQQueueManager? _queueManager;
    private MQQueue? _injectQueue;
    private readonly SemaphoreSlim _publishLock = new(1, 1);
    private volatile bool _isConnected;
    private readonly CancellationTokenSource _cts = new();
    private Task? _reconnectTask;
    private int _disposed;

    public string InjectDestination => _injectQueueName;
    public IReadOnlyList<string> CaptureDestinations => _captureQueues;
    public bool IsReady => _isConnected;

    public IbmMqMessageBus(
        string host, int port, string channel, string queueManager,
        string userId, string password, string injectQueue,
        IReadOnlyList<string> captureQueues, int captureSessionCount,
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
        _metrics = metrics;
        _logger = logger;
    }

    public Task InitializeAsync(CancellationToken cancellationToken)
    {
        Connect(isReconnect: false);
        _reconnectTask = ReconnectLoopAsync(_cts.Token);
        return Task.CompletedTask;
    }

    private void Connect(bool isReconnect)
    {
        try
        {
            var props = new Hashtable
            {
                [MQC.TRANSPORT_PROPERTY]   = MQC.TRANSPORT_MQSERIES_MANAGED,
                [MQC.HOST_NAME_PROPERTY]   = _host,
                [MQC.PORT_PROPERTY]        = _port,
                [MQC.CHANNEL_PROPERTY]     = _channel,
                [MQC.USER_ID_PROPERTY]     = _userId,
                [MQC.PASSWORD_PROPERTY]    = _password,
            };

            var qm = new MQQueueManager(_queueManagerName, props);
            _injectQueue  = qm.AccessQueue(_injectQueueName, MQC.MQOO_OUTPUT | MQC.MQOO_FAIL_IF_QUIESCING);
            _queueManager = qm;
            _isConnected  = true;

            if (isReconnect)
            {
                _metrics.BusReconnects.Add(1);
                InfrastructureLog.IbmMqConnectionRecovered(_logger);
            }
        }
        catch (MQException ex)
        {
            InfrastructureLog.IbmMqConnectionFailed(_logger, ex);
        }
    }

    public async ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default)
    {
        await _publishLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_injectQueue is null)
                throw new InvalidOperationException("IBM MQ inject queue not available — bus is reconnecting");

            var body = message.Body.ToArray();
            var msg = new MQMessage { Format = MQC.MQFMT_STRING };
            msg.Write(body, 0, body.Length);
            var pmo = new MQPutMessageOptions
            {
                Options = MQC.MQPMO_NO_SYNCPOINT | MQC.MQPMO_FAIL_IF_QUIESCING,
            };
            _injectQueue.Put(msg, pmo);
            InfrastructureLog.IbmMqPublished(_logger, _injectQueueName, body.Length);
        }
        finally
        {
            _publishLock.Release();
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

        var total = _captureQueues.Count * _captureSessionCount;
        var polls = new List<Task>(total);

        foreach (var q in _captureQueues)
            for (int i = 0; i < _captureSessionCount; i++)
                polls.Add(Task.Run(() => PollAsync(q, relay.Writer, cancellationToken), cancellationToken));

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
            try { await Task.WhenAll(polls).ConfigureAwait(false); } catch { }
        }
    }

    private async Task PollAsync(string queueName, ChannelWriter<ReadOnlyMemory<byte>> writer, CancellationToken ct)
    {
        var gmo = new MQGetMessageOptions
        {
            Options      = MQC.MQGMO_WAIT | MQC.MQGMO_FAIL_IF_QUIESCING | MQC.MQGMO_NO_SYNCPOINT,
            WaitInterval = 2_000,
        };

        while (!ct.IsCancellationRequested)
        {
            while ((_queueManager is null || !_isConnected) && !ct.IsCancellationRequested)
                await Task.Delay(1_000, ct).ConfigureAwait(false);

            if (ct.IsCancellationRequested) return;

            MQQueue? queue = null;
            try
            {
                queue = _queueManager!.AccessQueue(queueName, MQC.MQOO_INPUT_SHARED | MQC.MQOO_FAIL_IF_QUIESCING);
                InfrastructureLog.IbmMqPollSessionStarted(_logger, queueName);

                while (!ct.IsCancellationRequested && _isConnected)
                {
                    var msg = new MQMessage();
                    try
                    {
                        queue.Get(msg, gmo);
                    }
                    catch (MQException e) when (e.ReasonCode == MQC.MQRC_NO_MSG_AVAILABLE)
                    {
                        continue;
                    }

                    if (msg.MessageLength == 0) continue;

                    // Keep raw format for comparison (MQC.MQFMT_STRING = "MQSTR   ", 8 chars with trailing spaces).
                    var rawFormat = msg.Format ?? string.Empty;
                    var mqFormat  = rawFormat.TrimEnd();
                    byte[] data;
                    if (rawFormat == MQC.MQFMT_STRING)
                    {
                        // ReadString uses msg.CharacterSet (sender's CCSID) to convert EBCDIC/other → .NET Unicode;
                        // re-encode as UTF-8 so our extractors always see consistent text bytes.
                        var text = msg.ReadString(msg.MessageLength);
                        data = System.Text.Encoding.UTF8.GetBytes(text);
                    }
                    else
                    {
                        data = new byte[msg.MessageLength];
                        msg.ReadFully(ref data);
                    }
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
                _isConnected = false;
                InfrastructureLog.IbmMqPollSessionLost(_logger, queueName);
                await Task.Delay(2_000, ct).ConfigureAwait(false);
            }
            finally
            {
                try { queue?.Close(); } catch { }
            }
        }
    }

    private async Task ReconnectLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try { await Task.Delay(5_000, ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }

            if (_isConnected) continue;

            if (_queueManager is not null)
            {
                // Try to recover the existing queue manager before giving up.
                try
                {
                    try { _injectQueue?.Close(); } catch { }
                    _injectQueue  = _queueManager.AccessQueue(_injectQueueName, MQC.MQOO_OUTPUT | MQC.MQOO_FAIL_IF_QUIESCING);
                    _isConnected  = true;
                    _metrics.BusReconnects.Add(1);
                    InfrastructureLog.IbmMqConnectionRecovered(_logger);
                    continue;
                }
                catch
                {
                    // Queue manager is permanently dead — discard and create a fresh connection.
                    try { _injectQueue?.Close(); } catch { }
                    try { _queueManager.Disconnect(); } catch { }
                    _injectQueue  = null;
                    _queueManager = null;
                }
            }

            Connect(isReconnect: true);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

        _isConnected = false;
        await _cts.CancelAsync().ConfigureAwait(false);
        _publishLock.Dispose();

        if (_reconnectTask is not null)
            try { await _reconnectTask.ConfigureAwait(false); } catch { }

        try { _injectQueue?.Close(); } catch { }
        try { _queueManager?.Disconnect(); } catch { }
        _cts.Dispose();
    }
}
