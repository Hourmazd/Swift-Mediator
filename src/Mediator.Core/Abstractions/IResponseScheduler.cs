namespace Mediator.Core.Abstractions;

public interface IResponseScheduler
{
    ValueTask PaceAsync(CancellationToken ct);
}
