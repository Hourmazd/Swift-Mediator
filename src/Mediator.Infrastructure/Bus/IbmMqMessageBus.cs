using System.Text;
using System.Threading.Channels;
using IBM.XMS;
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
    private readonly string _queueManager;
    private readonly string _userId;
    private readonly string _password;
    private readonly string _injectQueue;
    private readonly IReadOnlyList<string> _captureQueues;
    private readonly int _captureSessionCount;
    private readonly MediatorMetrics _metrics;
    private readonly ILogger<IbmMqMessageBus> _logger;

    private IConnection? _connection;
    private ISession? _publishSession;
    private IMessageProducer? _publishProducer;
    private readonly SemaphoreSlim _publishLock = new(1, 1);
    private volatile bool _isConnected;
    private readonly CancellationTokenSource _cts = new();
    private Task? _reconnectProbeTask;
    private int _disposed;

    public string InjectDestination => _injectQueue;
    public IReadOnlyList<string> CaptureDestinations => _captureQueues;
    public bool IsReady => _isConnected;

    public IbmMqMessageBus(
        string host,
        int port,
        string channel,
        string queueManager,
        string userId,
        string password,
        string injectQueue,
        IReadOnlyList<string> captureQueues,
        int captureSessionCount,
        MediatorMetrics metrics,
        ILogger<IbmMqMessageBus> logger)
    {
        _host = host;
        _port = port;
        _channel = channel;
        _queueManager = queueManager;
        _userId = userId;
        _password = password;
        _injectQueue = injectQueue;
        _captureQueues = captureQueues;
        _captureSessionCount = captureSessionCount;
        _metrics = metrics;
        _logger = logger;
    }

    public Task InitializeAsync(CancellationToken cancellationToken)
    {
        TryConnect(isReconnect: false);
        _reconnectProbeTask = ReconnectProbeLoopAsync(_cts.Token);
        return Task.CompletedTask;
    }

    private void TryConnect(bool isReconnect)
    {
        try
        {
            var factory = XMSFactoryFactory.GetInstance(XMSC.CT_WMQ);
            var cf = factory.CreateConnectionFactory();
            cf.SetStringProperty(XMSC.WMQ_HOST_NAME, _host);
            cf.SetIntProperty(XMSC.WMQ_PORT, _port);
            cf.SetStringProperty(XMSC.WMQ_CHANNEL, _channel);
            cf.SetStringProperty(XMSC.WMQ_QUEUE_MANAGER, _queueManager);
            cf.SetIntProperty(XMSC.WMQ_CONNECTION_MODE, XMSC.WMQ_CM_CLIENT);
            cf.SetIntProperty(XMSC.WMQ_CLIENT_RECONNECT_OPTIONS, XMSC.WMQ_CLIENT_RECONNECT);
            cf.SetIntProperty(XMSC.WMQ_CLIENT_RECONNECT_TIMEOUT, 300);

            var conn = cf.CreateConnection(_userId, _password);
            conn.ExceptionListener = new ExceptionListener(OnConnectionException);
            conn.Start();

            _publishSession = conn.CreateSession(false, AcknowledgeMode.AutoAcknowledge);
            var dest = _publishSession.CreateQueue(_injectQueue);
            _publishProducer = _publishSession.CreateProducer(dest);

            _connection = conn;
            _isConnected = true;

            if (isReconnect)
            {
                _metrics.BusReconnects.Add(1);
                InfrastructureLog.IbmMqConnectionRecovered(_logger);
            }
        }
        catch (Exception ex)
        {
            InfrastructureLog.IbmMqConnectionFailed(_logger, ex);
        }
    }

    public async ValueTask PublishAsync(BusMessage message, CancellationToken cancellationToken = default)
    {
        await _publishLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var msg = _publishSession!.CreateBytesMessage();
            msg.WriteBytes(message.Body.ToArray());
            _publishProducer!.Send(msg);
            InfrastructureLog.IbmMqPublished(_logger, _injectQueue, message.Body.Length);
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
        while (_connection is null)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await Task.Delay(1_000, cancellationToken).ConfigureAwait(false);
        }

        var relay = Channel.CreateBounded<ReadOnlyMemory<byte>>(
            new BoundedChannelOptions(10_000)
            {
                FullMode = BoundedChannelFullMode.DropWrite,
                SingleReader = true,
                SingleWriter = false,
                AllowSynchronousContinuations = false,
            });

        var totalConsumers = _captureQueues.Count * _captureSessionCount;
        var sessions = new ISession[totalConsumers];
        var consumers = new IMessageConsumer[totalConsumers];
        var writer = relay.Writer;
        int idx = 0;

        foreach (var queueName in _captureQueues)
        {
            for (int i = 0; i < _captureSessionCount; i++)
            {
                sessions[idx] = _connection!.CreateSession(false, AcknowledgeMode.AutoAcknowledge);
                var dest = sessions[idx].CreateQueue(queueName);
                consumers[idx] = sessions[idx].CreateConsumer(dest);
                var capturedQueue = queueName;
                consumers[idx].MessageListener = new MessageListener(msg =>
                {
                    byte[] data;
                    if (msg is IBytesMessage bm)
                    {
                        InfrastructureLog.IbmMqMessageReceived(_logger, "bytes", capturedQueue);
                        data = new byte[(int)bm.BodyLength];
                        bm.ReadBytes(data);
                    }
                    else if (msg is ITextMessage tm)
                    {
                        InfrastructureLog.IbmMqMessageReceived(_logger, "text", capturedQueue);
                        data = Encoding.UTF8.GetBytes(tm.Text ?? string.Empty);
                    }
                    else
                    {
                        InfrastructureLog.IbmMqUnknownMessageType(_logger, msg.GetType().Name, capturedQueue);
                        return;
                    }
                    if (!writer.TryWrite(data))
                        InfrastructureLog.IbmMqRelayChannelFull(_logger);
                });
                idx++;
            }
        }

        InfrastructureLog.IbmMqConsumersStarted(_logger, totalConsumers, string.Join(", ", _captureQueues));

        try
        {
            await foreach (var body in relay.Reader
                .ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                await handler(new BusMessage(body, MessageFormatSniffer.Sniff(body.Span)), cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) { }
        finally
        {
            relay.Writer.TryComplete();
            for (int i = 0; i < totalConsumers; i++)
            {
                try { consumers[i].Close(); } catch { }
                try { sessions[i].Close(); } catch { }
            }
        }
    }

    private void OnConnectionException(Exception ex)
    {
        _isConnected = false;
        InfrastructureLog.IbmMqConnectionLost(_logger);
    }

    private async Task ReconnectProbeLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try { await Task.Delay(5_000, ct).ConfigureAwait(false); }
            catch (OperationCanceledException) { return; }

            if (_isConnected)
                continue;

            if (_connection is null)
            {
                TryConnect(isReconnect: true);
                continue;
            }

            ISession? probe = null;
            try
            {
                probe = _connection.CreateSession(false, AcknowledgeMode.AutoAcknowledge);
                _isConnected = true;
                _metrics.BusReconnects.Add(1);
                InfrastructureLog.IbmMqConnectionRecovered(_logger);
            }
            catch { }
            finally
            {
                try { probe?.Close(); } catch { }
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;

        _isConnected = false;
        await _cts.CancelAsync().ConfigureAwait(false);
        _publishLock.Dispose();

        if (_reconnectProbeTask is not null)
            try { await _reconnectProbeTask.ConfigureAwait(false); } catch { }

        try { _publishProducer?.Close(); } catch { }
        try { _publishSession?.Close(); } catch { }

        if (_connection is not null)
        {
            try { _connection.Stop(); } catch { }
            try { _connection.Close(); } catch { }
        }

        _cts.Dispose();
    }
}
