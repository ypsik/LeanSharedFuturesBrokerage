using Bybit.Net;
using Bybit.Net.Objects.Options;
using Microsoft.Extensions.Options;
using Bybit.Net.Clients;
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
    public class BybitFuturesBrokerageFactory : BrokerageFactory
    {
        public BybitFuturesBrokerageFactory() : base(typeof(BybitFuturesBrokerage))
        {
        }

        public override Dictionary<string, string> BrokerageData => new Dictionary<string, string>
        {
            { "bybit-api-key", Config.Get("bybit-api-key") },
            { "bybit-api-secret",  Config.Get("bybit-api-secret")  },
            { "bybit-hedge-mode", Config.Get("bybit-hedge-mode", "false") },
        };

        public override IBrokerageModel GetBrokerageModel(IOrderProvider orderProvider)
        {
            return new BybitBrokerageModel(AccountType.Margin);
        }

        public override IBrokerage CreateBrokerage(LiveNodePacket job, IAlgorithm algorithm)
        {
            var errors = new List<string>();

            var address = Read<string>(job.BrokerageData, "bybit-api-key", errors);
            var secret = Read<string>(job.BrokerageData, "bybit-api-secret", errors);

            if (errors.Any())
                throw new ArgumentException(string.Join(Environment.NewLine, errors));

            errors = new List<string>();

            var credentials = new BybitCredentials(address, secret);

            var restClient = new BybitRestClient(options =>
            {
                options.ApiCredentials = credentials;
                options.OutputOriginalData = true;
            });

            var socketOptions = new BybitSocketOptions();
                socketOptions.ApiCredentials = credentials;
                socketOptions.DelayAfterConnect = TimeSpan.FromMilliseconds(500);
                socketOptions.SocketIndividualSubscriptionCombineTarget = 50;

            var socketClient = new BybitSocketClient(Options.Create(socketOptions), new LeanLoggerFactory());

            // --- Aggregator & Holdings Setup ---
            var aggregator = Composer.Instance.GetPart<IDataAggregator>();

            Func<List<Holding>> getHoldingsFunc = () =>
                algorithm.Securities.Values
                    .Where(x => x.Holdings.Quantity != 0)
                    .Select(x => new Holding(x))
                    .ToList();

            algorithm.Settings.DatabasesRefreshPeriod = TimeSpan.FromDays(36500);

            var hedgeMode = Config.GetBool("bybit-hedge-mode", false);

            var brokerage = new BybitFuturesBrokerage(algorithm, restClient, socketClient, aggregator, getHoldingsFunc, hedgeMode);

            // Register with MEF Composer so Lean reuses this instance when
            // resolving IDataQueueHandler instead of trying to construct a new one
            Composer.Instance.AddPart<IDataQueueHandler>(brokerage);

            return brokerage;
        }

        public override void Dispose() { }
    }
}