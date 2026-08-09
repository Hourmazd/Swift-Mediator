using FluentAssertions;
using Mediator.Core.Correlator;
using Mediator.Core.Domain;
using Xunit;

namespace Mediator.Tests.Correlator;

/// <summary>
/// Unit tests for <see cref="RequestReplyCorrelator"/>, verifying the happy path,
/// timeout and cancellation behaviour, duplicate-UETR rejection, dictionary leak
/// prevention across all outcomes, concurrent completion races, and 10 k concurrent
/// pending requests without deadlock.
/// </summary>
public sealed class RequestReplyCorrelatorTests
{
    private static readonly TimeSpan LongTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan ShortTimeout = TimeSpan.FromMilliseconds(30);

    private static CapturedReply Reply(string uetr = "e23a4928-879e-4e44-b049-59eb16361a49") =>
        new(uetr, ReadOnlyMemory<byte>.Empty, 0L);

    // ── Happy path ────────────────────────────────────────────────────────────

    [Fact]
    public async Task RegisterAsync_WhenCompleted_ReturnsCapturedReply()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        var expected = Reply(uetr);

        var task = sut.RegisterAsync(uetr, LongTimeout);
        sut.TryComplete(uetr, expected);

        var result = await task;
        result.Should().Be(expected);
    }

    [Fact]
    public async Task RegisterAsync_AfterCompletion_PendingCountIsZero()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";

        var task = sut.RegisterAsync(uetr, LongTimeout);
        sut.TryComplete(uetr, Reply(uetr));
        await task;

        sut.PendingCount.Should().Be(0);
    }

    // ── Timeout ───────────────────────────────────────────────────────────────

    [Fact]
    public async Task RegisterAsync_WhenTimedOut_ThrowsOperationCanceledException()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";

        Func<Task> act = () => sut.RegisterAsync(uetr, ShortTimeout);

        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task RegisterAsync_AfterTimeout_PendingCountIsZero()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";

        try { await sut.RegisterAsync(uetr, ShortTimeout); } catch (OperationCanceledException) { }

        sut.PendingCount.Should().Be(0);
    }

    // ── Caller cancellation ───────────────────────────────────────────────────

    [Fact]
    public async Task RegisterAsync_WhenCallerCancels_ThrowsOperationCanceledException()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        using var cts = new CancellationTokenSource();

        var task = sut.RegisterAsync(uetr, LongTimeout, cts.Token);
        cts.Cancel();

        await task.Awaiting(t => t).Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task RegisterAsync_AfterCallerCancellation_PendingCountIsZero()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        using var cts = new CancellationTokenSource();

        var task = sut.RegisterAsync(uetr, LongTimeout, cts.Token);
        cts.Cancel();
        try { await task; } catch (OperationCanceledException) { }

        sut.PendingCount.Should().Be(0);
    }

    [Fact]
    public async Task RegisterAsync_AlreadyCancelledToken_ThrowsImmediately()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        Func<Task> act = () => sut.RegisterAsync(uetr, LongTimeout, cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        sut.PendingCount.Should().Be(0);
    }

    // ── TryComplete edge cases ────────────────────────────────────────────────

    [Fact]
    public void TryComplete_UnknownUetr_ReturnsFalse()
    {
        var sut = new RequestReplyCorrelator();

        var result = sut.TryComplete("e23a4928-879e-4e44-b049-59eb16361a49", Reply());

        result.Should().BeFalse();
    }

    [Fact]
    public async Task TryComplete_AfterTimeout_ReturnsFalse()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";

        try { await sut.RegisterAsync(uetr, ShortTimeout); } catch (OperationCanceledException) { }

        sut.TryComplete(uetr, Reply(uetr)).Should().BeFalse();
    }

    // ── Duplicate registration ────────────────────────────────────────────────

    [Fact]
    public async Task RegisterAsync_DuplicateUetr_ThrowsInvalidOperationException()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        using var cts = new CancellationTokenSource();

        var first = sut.RegisterAsync(uetr, LongTimeout, cts.Token);

        Func<Task> act = () => sut.RegisterAsync(uetr, LongTimeout);
        await act.Should().ThrowAsync<InvalidOperationException>();

        // Clean up the first registration
        cts.Cancel();
        try { await first; } catch (OperationCanceledException) { }
    }

    // ── Concurrent completion race ────────────────────────────────────────────

    [Fact]
    public async Task TryComplete_ConcurrentRace_ExactlyOneSucceeds()
    {
        var sut = new RequestReplyCorrelator();
        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";

        var task = sut.RegisterAsync(uetr, LongTimeout);

        var results = await Task.WhenAll(
            Task.Run(() => sut.TryComplete(uetr, Reply(uetr))),
            Task.Run(() => sut.TryComplete(uetr, Reply(uetr))),
            Task.Run(() => sut.TryComplete(uetr, Reply(uetr))));

        results.Count(r => r).Should().Be(1);
        await task;
        sut.PendingCount.Should().Be(0);
    }

    // ── 10k concurrent ────────────────────────────────────────────────────────

    [Fact]
    public async Task RegisterAsync_TenThousandConcurrent_AllCompleteNoDeadlock()
    {
        var sut = new RequestReplyCorrelator();
        const int count = 10_000;

        var uetrs = Enumerable.Range(0, count)
            .Select(i => $"{i:x8}-0000-4000-8000-000000000000")
            .ToArray();

        var registrations = uetrs
            .Select(u => sut.RegisterAsync(u, LongTimeout))
            .ToArray();

        await Task.WhenAll(uetrs.Select(u =>
            Task.Run(() => sut.TryComplete(u, new CapturedReply(u, ReadOnlyMemory<byte>.Empty, 0L)))));

        await Task.WhenAll(registrations);

        sut.PendingCount.Should().Be(0);
    }
}
