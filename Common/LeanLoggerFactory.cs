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
                if (logLevel >= LogLevel.Warning) return true;
                // Nur um die volle Stunde (XX:59:50 - XX:00:15) alles inkl. Debug/Trace loggen
                var sec = DateTime.UtcNow.Minute * 60 + DateTime.UtcNow.Second;
                return sec >= 3590 || sec <= 15;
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
