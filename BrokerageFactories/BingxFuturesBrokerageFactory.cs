using BingX.Net;
using BingX.Net.Objects.Options;
using Microsoft.Extensions.Options;
using BingX.Net.Clients;
using HyperLiquid.Net;
using HyperLiquid.Net.Clients;
using QuantConnect;
using QuantConnect.Brokerages;
using QuantConnect.Configuration;
using QuantConnect.Data;
using QuantConnect.Interfaces;
using QuantConnect.Packets;
using QuantConnect.Securities;
using QuantConnect.Util;
using SilverQuant.Lean.Brokerages.Futures.Implementations;
using SilverQuant.Lean.Brokerages.Futures.Shared.BrokerageModels;
using SilverQuant.Lean.Brokerages.Futures.Shared.Common;
using System;
using System.Collections.Generic;
using System.Text;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.BrokerageFactories
{
    public class BingxFuturesBrokerageFactory : BrokerageFactory
    {
        public BingxFuturesBrokerageFactory() : base(typeof(BingxFuturesBrokerage))
        {
            Market.Add("bingx", 904);

            var mhdb = MarketHoursDatabase.FromDataFolder();
            var alwaysOpen = SecurityExchangeHours.AlwaysOpen(TimeZones.Utc);

            mhdb.SetEntry("bingx", null, SecurityType.CryptoFuture, alwaysOpen, TimeZones.Utc);
        }

        public override Dictionary<string, string> BrokerageData => new Dictionary<string, string>
        {
            { "bingx-api-key", Config.Get("bingx-api-key") },
            { "bingx-api-secret",  Config.Get("bingx-api-secret")  },
            { "bingx-hedge-mode", Config.Get("bingx-hedge-mode", "true") },
            { "bingx-use-depth-book-ticker", Config.Get("bingx-use-depth-book-ticker", "false") },
        };

        public override IBrokerageModel GetBrokerageModel(IOrderProvider orderProvider)
        {
            return new HyperliquidBrokerageModel(AccountType.Margin);
        }

        public override IBrokerage CreateBrokerage(LiveNodePacket job, IAlgorithm algorithm)
        {
            var errors = new List<string>();

            var address = Read<string>(job.BrokerageData, "bingx-api-key", errors);
            var secret = Read<string>(job.BrokerageData, "bingx-api-secret", errors);

            if (errors.Any())
                throw new ArgumentException(string.Join(Environment.NewLine, errors));

            errors = [];

            var credentials = new BingXCredentials(address, secret);

            var restClient = new BingXRestClient(options =>
            {
                options.ApiCredentials = credentials;
                options.OutputOriginalData = true;
            });

            var socketOptions = new BingXSocketOptions();
                socketOptions.ApiCredentials = credentials;
                socketOptions.DelayAfterConnect = TimeSpan.FromMilliseconds(500);
                socketOptions.SocketIndividualSubscriptionCombineTarget = 50;

            var socketClient = new BingXSocketClient(Options.Create(socketOptions), new LeanLoggerFactory());

            // --- Aggregator & Holdings Setup ---
            var aggregator = Composer.Instance.GetPart<IDataAggregator>();

            Func<List<Holding>> getHoldingsFunc = () =>
                [.. algorithm.Securities.Values
                    .Where(x => x.Holdings.Quantity != 0)
                    .Select(x => new Holding(x))];

            algorithm.Settings.DatabasesRefreshPeriod = TimeSpan.FromDays(36500);

            var hedgeMode = Config.GetBool("bingx-hedge-mode", true);
            var useDepthBookTicker = Config.GetBool("bingx-use-depth-book-ticker", false);

            var brokerage = new BingxFuturesBrokerage(algorithm, restClient, socketClient, aggregator, getHoldingsFunc, hedgeMode, useDepthBookTicker);

            // Register with MEF Composer so Lean reuses this instance when
            // resolving IDataQueueHandler instead of trying to construct a new one
            Composer.Instance.AddPart<IDataQueueHandler>(brokerage);

            return brokerage;
        }

        public override void Dispose() { }
    }
}