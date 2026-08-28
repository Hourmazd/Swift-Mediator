using System.Diagnostics;
using FluentAssertions;
using Mediator.Core.Scheduling;
using Xunit;

namespace Mediator.Tests.Scheduling;

public sealed class ResponseSchedulerTests
{
    [Fact]
    public async Task PaceAsync_ZeroMs_CompletesWithoutDelay()
    {
        var scheduler = new ResponseScheduler(0, 0);
        var sw = Stopwatch.StartNew();
        await scheduler.PaceAsync(CancellationToken.None);
        sw.Elapsed.Should().BeLessThan(TimeSpan.FromMilliseconds(200));
    }

    [Fact]
    public async Task PaceAsync_FixedMs_DelaysAtLeastMinimum()
    {
        var scheduler = new ResponseScheduler(50, 50);
        var sw = Stopwatch.StartNew();
        await scheduler.PaceAsync(CancellationToken.None);
        sw.Stop();
        sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(30);
        sw.ElapsedMilliseconds.Should().BeLessThan(5_000);
    }

    [Fact]
    public async Task PaceAsync_WithRange_DelaysWithinBounds()
    {
        var scheduler = new ResponseScheduler(20, 80);
        var sw = Stopwatch.StartNew();
        await scheduler.PaceAsync(CancellationToken.None);
        sw.Stop();
        sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(10);
        sw.ElapsedMilliseconds.Should().BeLessThan(5_000);
    }

    [Fact]
    public async Task PaceAsync_Cancelled_Throws()
    {
        var scheduler = new ResponseScheduler(5000, 10000);
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await FluentActions
            .Awaiting(() => scheduler.PaceAsync(cts.Token).AsTask())
            .Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task NoOpResponseScheduler_AlwaysCompletesImmediately()
    {
        var sw = Stopwatch.StartNew();
        await NoOpResponseScheduler.Instance.PaceAsync(CancellationToken.None);
        sw.Elapsed.Should().BeLessThan(TimeSpan.FromMilliseconds(100));
    }
}
