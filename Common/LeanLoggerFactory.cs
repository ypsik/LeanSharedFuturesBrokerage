using Microsoft.Extensions.Logging;
using System;
using System.Collections.Generic;
using System.Text;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.Common
{
    internal sealed class LeanLoggerFactory : ILoggerFactory
    {
        public ILogger CreateLogger(string categoryName) => new LeanLogger(categoryName);
        public void AddProvider(ILoggerProvider provider) { }
        public void Dispose() { }

        private sealed class LeanLogger(string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel)
            {
                // Keine periodischen Diagnose-Logs rund um den Stundenwechsel.
                // Warnungen und Fehler bleiben dauerhaft aktiv.
                return logLevel >= LogLevel.Warning;
            }

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (!IsEnabled(logLevel)) return;
                var msg = $"[CX:{category}:{logLevel}] {formatter(state, exception)}" + (exception != null ? $" | EX: {exception}" : "");
                QuantConnect.Logging.Log.Trace(msg);
            }
        }
    }
}
