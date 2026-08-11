using System.Globalization;
using Microsoft.Extensions.Logging;

namespace NullSink;

/// <summary>
/// Minimal logger so the bus adapters have somewhere to report connection loss and recovery.
/// Deliberately dependency-free: this is a calibration tool, and a logging framework here would
/// be one more thing to keep in step with the application's versions.
/// </summary>
internal sealed class ConsoleLogger<T> : ILogger<T>
{
    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        ArgumentNullException.ThrowIfNull(formatter);
        if (!IsEnabled(logLevel)) return;

        Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"[{logLevel}] {formatter(state, exception)}{(exception is null ? string.Empty : " " + exception.Message)}"));
    }
}
