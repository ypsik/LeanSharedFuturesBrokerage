using System;
using System.Collections.Generic;
using QuantConnect;
using QuantConnect.Data.Market;
using QuantConnect.Securities;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.Funding
{
    public class DynamicCryptoFutureFundingModel : IMarginInterestRateModel
    {
        private readonly Dictionary<Symbol, DateTime> _lastApplied = new();

        public void ApplyMarginInterestRate(MarginInterestRateParameters marginInterestRateParameters)
        {
            var security = marginInterestRateParameters.Security;
            var marginInterest = security.Cache.GetData<MarginInterestRate>();

            if (marginInterest == null || marginInterest.IsFillForward)
            {
                return;
            }

            var eventTime = marginInterest.EndTime;
            if (_lastApplied.TryGetValue(security.Symbol, out var lastTime) && eventTime <= lastTime)
            {
                return;
            }

            // Timestamp sofort als verarbeitet markieren, auch wenn aktuell keine Position offen ist
            // -> verhindert nachträgliches Buchen bei Entry kurz nach einem Funding-Event
            _lastApplied[security.Symbol] = eventTime;

            var holdings = security.Holdings;
            if (!holdings.Invested)
            {
                return;
            }

            // Stale-Data-Schutz (bei Resolution.Minute reichen 5 Min statt 1h)
            if ((security.LocalTime - eventTime) > TimeSpan.FromMinutes(5))
            {
                return;
            }

            // Liefert ConvertibleCashAmount inkl. Vorzeichen (+ Long / - Short) und passender Settlement-Währung
            var positionValue = holdings.GetQuantityValue(holdings.Quantity);

            // Positives Funding: Longs zahlen (-), Shorts erhalten (+)
            // Negatives Funding: Longs erhalten (+), Shorts zahlen (-)
            var fundingCashflow = -positionValue.Amount * marginInterest.InterestRate;

            positionValue.Cash.AddAmount(fundingCashflow);
        }
    }
}
