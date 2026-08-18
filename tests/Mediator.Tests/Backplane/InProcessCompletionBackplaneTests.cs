using FluentAssertions;
using Mediator.Core.Backplane;
using Mediator.Core.Domain;
using Xunit;

namespace Mediator.Tests.Backplane;

public sealed class InProcessCompletionBackplaneTests
{
    private static CompletionMessage AMessage(string uetr = "e23a4928-879e-4e44-b049-59eb16361a49") =>
        new(uetr, ReadOnlyMemory<byte>.Empty, 100L);

    [Fact]
    public async Task PublishCompletionAsync_WithSubscriber_HandlerReceivesMessage()
    {
        var sut = new InProcessCompletionBackplane();
        CompletionMessage? received = null;
        await sut.SubscribeAsync(msg => { received = msg; return Task.CompletedTask; });

        var message = AMessage();
        await sut.PublishCompletionAsync(message);

        received.Should().Be(message);
    }

    [Fact]
    public async Task PublishCompletionAsync_WithoutSubscriber_DoesNotThrow()
    {
        var sut = new InProcessCompletionBackplane();

        Func<Task> act = () => sut.PublishCompletionAsync(AMessage()).AsTask();

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task PublishCompletionAsync_MultipleTimes_HandlerCalledEachTime()
    {
        var sut = new InProcessCompletionBackplane();
        var callCount = 0;
        await sut.SubscribeAsync(msg => { callCount++; return Task.CompletedTask; });

        for (var i = 0; i < 5; i++)
            await sut.PublishCompletionAsync(AMessage());

        callCount.Should().Be(5);
    }

    [Fact]
    public async Task SubscribeAsync_ReplacesExistingHandler()
    {
        var sut = new InProcessCompletionBackplane();
        var firstCalled = false;
        var secondCalled = false;

        await sut.SubscribeAsync(msg => { firstCalled = true; return Task.CompletedTask; });
        await sut.SubscribeAsync(msg => { secondCalled = true; return Task.CompletedTask; });

        await sut.PublishCompletionAsync(AMessage());

        firstCalled.Should().BeFalse();
        secondCalled.Should().BeTrue();
    }

    [Fact]
    public async Task PublishCompletionAsync_IntegratesWithCorrelator_CompletesReply()
    {
        var correlator = new Mediator.Core.Correlator.RequestReplyCorrelator();
        var sut = new InProcessCompletionBackplane();

        await sut.SubscribeAsync(msg =>
        {
            var reply = new CapturedReply(msg.CorrelationKey, msg.Payload, msg.CapturedUtcTicks);
            correlator.TryComplete(msg.CorrelationKey, reply);
            return Task.CompletedTask;
        });

        const string uetr = "e23a4928-879e-4e44-b049-59eb16361a49";
        var replyPayload = new byte[] { 1, 2, 3 };

        var pendingTask = correlator.RegisterAsync(uetr, TimeSpan.FromSeconds(5));
        await sut.PublishCompletionAsync(new CompletionMessage(uetr, replyPayload, 42L));

        var result = await pendingTask;
        result.CorrelationKey.Should().Be(uetr);
        result.CapturedUtcTicks.Should().Be(42L);
        result.Payload.ToArray().Should().Equal(replyPayload);
    }
}
