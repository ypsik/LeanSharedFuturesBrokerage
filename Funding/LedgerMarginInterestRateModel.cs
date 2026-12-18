using QuantConnect.Data.Market;
using QuantConnect.Securities;
using System;
using System.Globalization;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.Funding
{
    public sealed class LedgerMarginInterestRateModel : IMarginInterestRateModel
    {
        private readonly IMarginInterestRateModel _inner;
        private readonly FundingLedger _ledger;
        private readonly string _source;

        public LedgerMarginInterestRateModel(
            IMarginInterestRateModel inner,
            FundingLedger ledger,
            string source = "MarginInterestRateModel")
        {
            _inner = inner ?? throw new ArgumentNullException(nameof(inner));
            _ledger = ledger ?? throw new ArgumentNullException(nameof(ledger));
            _source = source ?? throw new ArgumentNullException(nameof(source));
        }

        public void ApplyMarginInterestRate(MarginInterestRateParameters marginInterestRateParameters)
        {
            var security = marginInterestRateParameters.Security;
            var holdings = security.Holdings;

            bool wasInvested = holdings.Invested;
            decimal quantity = holdings.Quantity;
            decimal price = security.Price;
            Cash? settlementCash = null;
            decimal balanceBefore = 0m;
            decimal notional = 0m;

            if (wasInvested)
            {
                var positionValue = holdings.GetQuantityValue(quantity);
                settlementCash = positionValue.Cash;
                balanceBefore = settlementCash.Amount;
                notional = positionValue.Amount;
            }

            // CashBook remains Single Source of Truth in the inner model
            _inner.ApplyMarginInterestRate(marginInterestRateParameters);

            if (!wasInvested || settlementCash == null)
                return;

            var actualCashFlow = settlementCash.Amount - balanceBefore;
            if (actualCashFlow == 0m)
                return;

            var marginInterest = security.Cache.GetData<MarginInterestRate>();
            var rate = marginInterest?.InterestRate ?? 0m;
            var eventTimeUtc = DateTime.SpecifyKind(
                marginInterest?.EndTime ?? security.LocalTime,
                DateTimeKind.Utc);

            var dedupKey = string.Format(
                CultureInfo.InvariantCulture,
                "{0}:{1:O}:{2}:{3}",
                security.Symbol,
                eventTimeUtc,
                quantity,
                actualCashFlow);

            var entry = new FundingLedgerEntry(
                UtcTime: eventTimeUtc,
                Symbol: security.Symbol.ToString(),
                Ticker: security.Symbol.Value,
                Quantity: quantity,
                Price: price,
                Notional: notional,
                InterestRate: rate,
                CashFlow: actualCashFlow,
                Currency: settlementCash.Symbol,
                Source: _source
            );

            _ledger.TryRecord(entry, dedupKey);
        }
    }
}
