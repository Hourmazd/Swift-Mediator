// Null sink - stands in for a vendor messaging hub.
//
// It does exactly what the product under test does, and nothing else: consume an MT message
// from the inject queue, produce an MX message carrying the same UETR, and put it on the
// capture queue. No routing rules, no validation, no database.
//
// It exists for two reasons:
//
//   1. Calibration. To know what the mediator itself costs, and how many replicas a target rate
//      needs, we have to run the whole path with nothing on the far side. Any number measured
//      against a real vendor includes that vendor; only this tells us about our own harness.
//
//   2. Proving the harness before a vendor exists. On the first day a vendor environment is
//      available we want to be debugging their product, not discovering that our own generator,
//      mediator and backplane were never wired up correctly.
//
// It reuses the mediator's own bus adapters with the queue names swapped, so it speaks exactly
// the same protocol - same client library, same settings - rather than an approximation of it.
//
// Configuration, all environment variables, deliberately named the same as the mediator's so
// one ConfigMap shape covers both:
//
//   Bus__Provider              RabbitMq | IbmMq                  (default RabbitMq)
//   Bus__ConnectionString      RabbitMQ URI
//   Bus__InjectQueue           queue the mediator publishes to - we consume it
//   Bus__CaptureQueue          queue the mediator consumes from - we publish to it
//   Bus__IbmMq__Host/Port/Channel/QueueManager/UserId/Password
//   Bus__IbmMq__CaptureSessionCount
//
//   NullSink__DelayMs          simulated processing time per message   (default 0)
//   NullSink__PayloadBytes     pad the MX reply to this size           (default 0 = no padding)

using System.Globalization;
using System.Text;
using Mediator.Core.Abstractions;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Mediator.Core.Extractors;
using Mediator.Core.Observability;
using Mediator.Infrastructure.Bus;
using NullSink;

var config = SinkConfig.FromEnvironment();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    Console.WriteLine("shutting down");
    cts.Cancel();
};

var correlator = new RequestReplyCorrelator();
using var metrics = new MediatorMetrics(correlator);
var extractor = new MtUetrExtractor();

// The swap is the whole trick. The adapter publishes to whatever it was told is the inject
// destination and consumes from whatever it was told is the capture destination, so handing it
// the two names the other way round turns the mediator's bus into its mirror image.
await using IMessageBus bus = config.Provider switch
{
    "IbmMq" => new IbmMqMessageBus(
        config.IbmMqHost, config.IbmMqPort, config.IbmMqChannel, config.IbmMqQueueManager,
        config.IbmMqUserId, config.IbmMqPassword,
        injectQueue: config.CaptureQueue,
        captureQueue: config.InjectQueue,
        config.CaptureSessionCount,
        metrics,
        new ConsoleLogger<IbmMqMessageBus>()),

    _ => new RabbitMqMessageBus(
        config.ConnectionString,
        injectQueue: config.CaptureQueue,
        captureQueue: config.InjectQueue,
        metrics,
        new ConsoleLogger<RabbitMqMessageBus>()),
};

switch (bus)
{
    case IbmMqMessageBus ibm:
        await ibm.InitializeAsync(cts.Token).ConfigureAwait(false);
        break;
    case RabbitMqMessageBus rabbit:
        await rabbit.InitializeAsync(cts.Token).ConfigureAwait(false);
        break;
}

Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"null sink up  provider={config.Provider}"));
Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"  consuming from : {config.InjectQueue}"));
Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"  publishing to  : {config.CaptureQueue}"));
Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"  delay          : {config.DelayMs} ms"));
Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"  reply size     : {(config.PayloadBytes > 0 ? config.PayloadBytes + " bytes" : "minimal")}"));

long forwarded = 0;
long dropped = 0;

var stats = ReportStatsAsync(cts.Token);

await bus.StartCaptureConsumerAsync(
    async (message, ct) =>
    {
        // A message with no readable UETR can never be correlated, so forwarding it would only
        // produce a reply the mediator throws away. Count it instead - a non-zero drop count
        // means the generator is producing messages the correlation path cannot handle, which
        // is worth knowing before a vendor is blamed for lost messages.
        if (!extractor.TryExtract(message.Body.Span, MessageFormat.Mt, out var uetr))
        {
            Interlocked.Increment(ref dropped);
            return;
        }

        if (config.DelayMs > 0)
        {
            await Task.Delay(config.DelayMs, ct).ConfigureAwait(false);
        }

        var reply = MxBuilder.Build(uetr, config.PayloadBytes);
        await bus.PublishAsync(new BusMessage(reply, MessageFormat.Mx), ct).ConfigureAwait(false);
        Interlocked.Increment(ref forwarded);
    },
    cts.Token).ConfigureAwait(false);

await stats.ConfigureAwait(false);

Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"forwarded {Interlocked.Read(ref forwarded)}, dropped {Interlocked.Read(ref dropped)}"));

async Task ReportStatsAsync(CancellationToken ct)
{
    long previous = 0;
    var timer = new PeriodicTimer(TimeSpan.FromSeconds(5));
    try
    {
        while (await timer.WaitForNextTickAsync(ct).ConfigureAwait(false))
        {
            long total = Interlocked.Read(ref forwarded);
            long rate = (total - previous) / 5;
            previous = total;
            Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"{rate,7} msg/s   forwarded {total,10}   dropped {Interlocked.Read(ref dropped)}"));
        }
    }
    catch (OperationCanceledException)
    {
        // shutting down
    }
    finally
    {
        timer.Dispose();
    }
}
