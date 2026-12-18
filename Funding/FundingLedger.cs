using QuantConnect;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.Funding
{
    public readonly record struct FundingLedgerEntry(
        DateTime UtcTime,
        string Symbol,
        string Ticker,
        decimal Quantity,
        decimal Price,
        decimal Notional,
        decimal InterestRate,
        decimal CashFlow,
        string Currency,
        string Source
    );

    public sealed record FundingSummaryBySymbol(
        string Symbol,
        string Currency,
        decimal TotalCashFlow,
        decimal AvgRate,
        int Count
    );

    public sealed record FundingReportPayload(
        DateTime GeneratedUtc,
        decimal TotalFundingCashFlow,
        decimal TotalPositiveFunding,
        decimal TotalNegativeFunding,
        int EntryCount,
        IReadOnlyList<FundingSummaryBySymbol> BySymbol,
        IReadOnlyList<FundingLedgerEntry> Entries
    );

    public sealed class FundingLedger
    {
        private readonly object _sync = new();
        private readonly List<FundingLedgerEntry> _entries = [];
        private readonly HashSet<string> _seenKeys = new(StringComparer.Ordinal);

        public IReadOnlyList<FundingLedgerEntry> Entries
        {
            get
            {
                lock (_sync)
                    return _entries.ToArray();
            }
        }

        public int Count
        {
            get
            {
                lock (_sync)
                    return _entries.Count;
            }
        }

        public decimal TotalCashFlow
        {
            get
            {
                lock (_sync)
                    return _entries.Sum(e => e.CashFlow);
            }
        }

        public decimal TotalPositiveCashFlow
        {
            get
            {
                lock (_sync)
                    return _entries.Where(e => e.CashFlow > 0m).Sum(e => e.CashFlow);
            }
        }

        public decimal TotalNegativeCashFlow
        {
            get
            {
                lock (_sync)
                    return _entries.Where(e => e.CashFlow < 0m).Sum(e => e.CashFlow);
            }
        }

        public bool TryRecord(in FundingLedgerEntry entry, string? idempotencyKey = null)
        {
            lock (_sync)
            {
                if (!string.IsNullOrEmpty(idempotencyKey) && !_seenKeys.Add(idempotencyKey))
                    return false;

                _entries.Add(entry);
                return true;
            }
        }

        public decimal TotalCashFlowBySymbol(Symbol symbol)
        {
            var symbolText = symbol.ToString();
            lock (_sync)
            {
                return _entries
                    .Where(e => string.Equals(e.Symbol, symbolText, StringComparison.Ordinal))
                    .Sum(e => e.CashFlow);
            }
        }

        public FundingReportPayload BuildReport(DateTime generatedUtc)
        {
            FundingLedgerEntry[] snapshot;
            lock (_sync)
                snapshot = _entries.ToArray();

            var bySymbol = snapshot
                .GroupBy(e => (e.Symbol, e.Currency))
                .Select(g => new FundingSummaryBySymbol(
                    Symbol: g.Key.Symbol,
                    Currency: g.Key.Currency,
                    TotalCashFlow: g.Sum(x => x.CashFlow),
                    AvgRate: g.Average(x => x.InterestRate),
                    Count: g.Count()
                ))
                .OrderBy(x => x.Symbol, StringComparer.Ordinal)
                .ThenBy(x => x.Currency, StringComparer.Ordinal)
                .ToArray();

            return new FundingReportPayload(
                GeneratedUtc: generatedUtc,
                TotalFundingCashFlow: snapshot.Sum(e => e.CashFlow),
                TotalPositiveFunding: snapshot.Where(e => e.CashFlow > 0m).Sum(e => e.CashFlow),
                TotalNegativeFunding: snapshot.Where(e => e.CashFlow < 0m).Sum(e => e.CashFlow),
                EntryCount: snapshot.Length,
                BySymbol: bySymbol,
                Entries: snapshot
            );
        }

        public string ToJson(DateTime generatedUtc, bool indented = false)
        {
            var payload = BuildReport(generatedUtc);
            return JsonSerializer.Serialize(payload, new JsonSerializerOptions
            {
                WriteIndented = indented
            });
        }
    }
}
