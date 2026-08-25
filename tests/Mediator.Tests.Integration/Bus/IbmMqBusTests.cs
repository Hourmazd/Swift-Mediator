using System.Diagnostics.CodeAnalysis;
using System.Text;
using FluentAssertions;
using IBM.XMS;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Mediator.Core.Observability;
using Mediator.Infrastructure.Bus;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Mediator.Tests.Integration.Bus;

[SuppressMessage("Design", "CA1001", Justification = "Disposal handled by IAsyncLifetime.DisposeAsync")]
public sealed class IbmMqBusTests : IAsyncLifetime
{
    private const string DefaultHost = "localhost";
    private const int DefaultPort = 1414;
    private const string DefaultChannel = "DEV.APP.SVRCONN";
    private const string DefaultQueueManager = "QM1";
    private const string DefaultUserId = "app";
    private const string DefaultPassword = "passw0rd";

    private const string InjectQueue = "DEV.QUEUE.1";
    private const string CaptureQueue = "DEV.QUEUE.2";

    private IbmMqMessageBus? _bus;
    private MediatorMetrics? _metrics;
    private IConnection? _verifyConn;
    private ISession? _verifySession;
    private bool _available;

    public async Task InitializeAsync()
    {
        _available = await IsAvailableAsync().ConfigureAwait(false);
        if (!_available)
            return;

        _metrics = new MediatorMetrics(new RequestReplyCorrelator());
        _bus = new IbmMqMessageBus(
            DefaultHost, DefaultPort, DefaultChannel, DefaultQueueManager,
            DefaultUserId, DefaultPassword,
            InjectQueue, InjectQueue, [CaptureQueue],
            captureSessionCount: 2, injectPoolSize: 2, captureWaitIntervalMs: 2_000,
            usedForInject: true,
            _metrics, NullLogger<IbmMqMessageBus>.Instance);
        await _bus.InitializeAsync(CancellationToken.None).ConfigureAwait(false);

        _verifyConn = CreateRawConnection();
        _verifyConn.Start();
        _verifySession = _verifyConn.CreateSession(false, AcknowledgeMode.AutoAcknowledge);

        DrainQueue(_verifySession, InjectQueue);
        DrainQueue(_verifySession, CaptureQueue);
    }

    public async Task DisposeAsync()
    {
        if (_bus is not null)
            await _bus.DisposeAsync().ConfigureAwait(false);

        try { _verifySession?.Close(); } catch { }
        try { _verifyConn?.Stop(); } catch { }
        try { _verifyConn?.Close(); } catch { }

        _metrics?.Dispose();
    }

    [Fact]
    public async Task PublishAsync_MessageArrivesOnInjectQueue()
    {
        if (!_available)
            return;

        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var mt = $"{{3:{{121:{uetr}}}}}{{4:\n-}}";

        var received = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);

        var consumer = _verifySession!.CreateConsumer(_verifySession.CreateQueue(InjectQueue));
        consumer.MessageListener = new MessageListener(msg =>
        {
            if (msg is not IBytesMessage bm)
                return;
            var data = new byte[(int)bm.BodyLength];
            bm.ReadBytes(data);
            var text = Encoding.UTF8.GetString(data);
            if (text.Contains(uetr, StringComparison.Ordinal))
                received.TrySetResult(data);
        });

        await _bus!.PublishAsync(new BusMessage(Encoding.UTF8.GetBytes(mt), MessageFormat.Mt));

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var body = await received.Task.WaitAsync(cts.Token);

        consumer.Close();
        Encoding.UTF8.GetString(body).Should().Contain(uetr);
    }

    [Fact]
    public async Task StartCaptureConsumerAsync_HandlerInvokedForMessagesOnCaptureQueue()
    {
        if (!_available)
            return;

        var uetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        var mx = BuildMxReply(uetr);

        var received = new TaskCompletionSource<BusMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

        var consumeTask = _bus!.StartCaptureConsumerAsync((msg, _) =>
        {
            var text = Encoding.UTF8.GetString(msg.Body.Span);
            if (text.Contains(uetr, StringComparison.Ordinal))
                received.TrySetResult(msg);
            return Task.CompletedTask;
        }, cts.Token);

        var producer = _verifySession!.CreateProducer(_verifySession.CreateQueue(CaptureQueue));
        var bmsg = _verifySession.CreateBytesMessage();
        bmsg.WriteBytes(Encoding.UTF8.GetBytes(mx));
        producer.Send(bmsg);
        producer.Close();

        var msg = await received.Task.WaitAsync(cts.Token);
        cts.Cancel();
        try { await consumeTask.WaitAsync(TimeSpan.FromSeconds(2)); }
        catch (OperationCanceledException) { }

        Encoding.UTF8.GetString(msg.Body.Span).Should().Contain(uetr);
    }

    [Fact]
    public async Task PublishAsync_RoutesToFormatSpecificQueues_WhenDistinctQueuesConfigured()
    {
        if (!_available) return;

        const string MxInjectQueue = "DEV.QUEUE.3";

        await using var bus = new IbmMqMessageBus(
            DefaultHost, DefaultPort, DefaultChannel, DefaultQueueManager,
            DefaultUserId, DefaultPassword,
            InjectQueue, MxInjectQueue, [CaptureQueue],
            captureSessionCount: 1, injectPoolSize: 1, captureWaitIntervalMs: 2_000,
            usedForInject: true,
            _metrics!, NullLogger<IbmMqMessageBus>.Instance);
        await bus.InitializeAsync(CancellationToken.None);

        DrainQueue(_verifySession!, InjectQueue);
        DrainQueue(_verifySession!, MxInjectQueue);

        var mtUetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        await bus.PublishAsync(
            new BusMessage(Encoding.UTF8.GetBytes($"{{3:{{121:{mtUetr}}}}}{{4:\n-}}"), MessageFormat.Mt));

        var mxUetr = Guid.NewGuid().ToString("D").ToLowerInvariant();
        await bus.PublishAsync(
            new BusMessage(Encoding.UTF8.GetBytes(BuildMxReply(mxUetr)), MessageFormat.Mx));

        var mtReceived = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var mtConsumer = _verifySession!.CreateConsumer(_verifySession.CreateQueue(InjectQueue));
        mtConsumer.MessageListener = new MessageListener(msg =>
        {
            if (msg is not IBytesMessage bm) return;
            var data = new byte[(int)bm.BodyLength];
            bm.ReadBytes(data);
            if (Encoding.UTF8.GetString(data).Contains(mtUetr, StringComparison.Ordinal))
                mtReceived.TrySetResult(data);
        });
        using var mtCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var mtBody = await mtReceived.Task.WaitAsync(mtCts.Token);
        mtConsumer.Close();

        var mxReceived = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var mxConsumer = _verifySession.CreateConsumer(_verifySession.CreateQueue(MxInjectQueue));
        mxConsumer.MessageListener = new MessageListener(msg =>
        {
            if (msg is not IBytesMessage bm) return;
            var data = new byte[(int)bm.BodyLength];
            bm.ReadBytes(data);
            if (Encoding.UTF8.GetString(data).Contains(mxUetr, StringComparison.Ordinal))
                mxReceived.TrySetResult(data);
        });
        using var mxCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var mxBody = await mxReceived.Task.WaitAsync(mxCts.Token);
        mxConsumer.Close();

        DrainQueue(_verifySession, MxInjectQueue);

        Encoding.UTF8.GetString(mtBody).Should().Contain(mtUetr, "MT message must route to MT queue");
        Encoding.UTF8.GetString(mxBody).Should().Contain(mxUetr, "MX message must route to MX queue");
    }

    private static IConnection CreateRawConnection()
    {
        var factory = XMSFactoryFactory.GetInstance(XMSC.CT_WMQ);
        var cf = factory.CreateConnectionFactory();
        cf.SetStringProperty(XMSC.WMQ_HOST_NAME, DefaultHost);
        cf.SetIntProperty(XMSC.WMQ_PORT, DefaultPort);
        cf.SetStringProperty(XMSC.WMQ_CHANNEL, DefaultChannel);
        cf.SetStringProperty(XMSC.WMQ_QUEUE_MANAGER, DefaultQueueManager);
        cf.SetIntProperty(XMSC.WMQ_CONNECTION_MODE, XMSC.WMQ_CM_CLIENT);
        return cf.CreateConnection(DefaultUserId, DefaultPassword);
    }

    private static void DrainQueue(ISession session, string queueName)
    {
        var consumer = session.CreateConsumer(session.CreateQueue(queueName));
        while (consumer.ReceiveNoWait() is not null) { }
        consumer.Close();
    }

    private static Task<bool> IsAvailableAsync() =>
        Task.Run(() =>
        {
            try
            {
                var conn = CreateRawConnection();
                conn.Start();
                conn.Stop();
                conn.Close();
                return true;
            }
            catch
            {
                return false;
            }
        });

    private static string BuildMxReply(string uetr) =>
        $"""
        <?xml version="1.0" encoding="UTF-8"?>
        <Document xmlns="urn:iso:std:iso:20022:tech:xsd:pacs.008.001.08">
          <FIToFICstmrCdtTrf><CdtTrfTxInf><PmtId><UETR>{uetr}</UETR></PmtId></CdtTrfTxInf></FIToFICstmrCdtTrf>
        </Document>
        """;
}
