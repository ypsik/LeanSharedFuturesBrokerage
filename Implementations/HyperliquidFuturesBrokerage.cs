using Accord.IO;
using CryptoExchange.Net.Authentication;
using CryptoExchange.Net.Interfaces.Clients;
using CryptoExchange.Net.Objects;
using CryptoExchange.Net.Objects.Errors;
using CryptoExchange.Net.Objects.Sockets;
using CryptoExchange.Net.Requests;
using CryptoExchange.Net.SharedApis;
using Fasterflect;
using HyperLiquid.Net;
using HyperLiquid.Net.Clients;
using HyperLiquid.Net.Enums;
using HyperLiquid.Net.Objects.Models;
using QLNet;
using QuantConnect;
using QuantConnect.Algorithm.Framework.Selection;
using QuantConnect.Api;
using QuantConnect.Brokerages;
using QuantConnect.Data;
using QuantConnect.Data.Market;
using QuantConnect.Indicators;
using QuantConnect.Interfaces;
using QuantConnect.Logging;
using QuantConnect.Orders;
using QuantConnect.Securities;
using QuantConnect.Util;
using RestSharp;
using SilverQuant.Lean.Brokerages.Futures.Shared;
using SilverQuant.Lean.Brokerages.Futures.Shared.Common;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Reflection;
using System.Timers;

using CxCancelOrderRequest = CryptoExchange.Net.SharedApis.CancelOrderRequest;


namespace SilverQuant.Lean.Brokerages.Futures.Implementations
{
    public class HyperliquidFuturesBrokerage : SharedFuturesBrokerage
    {
        private HyperLiquidRestClient _restClient;
        private HyperLiquidSocketClient _socketClient;
        private HyperLiquidSocketClient _socketClientExData; // dedicated for ExchangeData (SubscribeFunding)

        private string? _vaultAdress;
        private readonly string[] _configuredDexes;
        private readonly HashSet<string> _isolatedOnlySymbols = new(StringComparer.OrdinalIgnoreCase);
        private HyperliquidIsolatedMarginOptions _isolatedMarginOptions = new();
        private HyperliquidIsolatedMarginManager? _isolatedMarginManager;

        private readonly object _fundingUpdateLock = new();
        private bool _fundingUpdateConnected = false;
        private UpdateSubscription? _fundingUpdateSubscription;

        public override decimal MinimumOrderNotionalValue => 10m;
        protected override int MaxHistoryLookbackMinutes => 5000;

        protected override string SettleAsset => "USDC";

        // 2. Trading-Instanz Konstruktor (Optionaler Parameter fix)
        internal HyperliquidFuturesBrokerage(
            IAlgorithm algorithm,
            HyperLiquidRestClient restClient,
            HyperLiquidSocketClient socketClient,
            string? vaultAddress,
            IDataAggregator aggregator,
            Func<List<Holding>>? getHoldingsFunc = null,
            IEnumerable<string>? dexes = null,
            HyperliquidIsolatedMarginOptions? isolatedMarginOptions = null)
            : base(algorithm, "hyperliquid")
        {
            _vaultAdress = vaultAddress;
            _configuredDexes = (dexes ?? Array.Empty<string>())
                .Where(d => !string.IsNullOrWhiteSpace(d) && !d.Equals("default", StringComparison.OrdinalIgnoreCase))
                .Select(d => d.Trim().ToLowerInvariant())
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToArray();
            Log.Trace($"{Name}: Account DEXes: default{(_configuredDexes.Length == 0 ? "" : ", " + string.Join(", ", _configuredDexes))}");
            _restClient = restClient;
            _socketClient = socketClient;
            _socketClientExData = new HyperLiquidSocketClient();

            PopulateSPDB();

            if (isolatedMarginOptions != null)
            {
                ConfigureIsolatedMarginManager(isolatedMarginOptions);
            }

            InitializeBase(
                restClient.FuturesApi.SharedClient,
                restClient.FuturesApi.SharedClient,
                socketClient.FuturesApi.SharedClient,
                socketClient.FuturesApi.SharedClient,
                socketClient.FuturesApi.SharedClient,
                socketClient.FuturesApi.SharedClient,
                restClient.FuturesApi.SharedClient,
                restClient.FuturesApi.SharedClient,
                aggregator,
                getHoldingsFunc,
                socketClient.FuturesApi.SharedClient);

        }

        public override bool IsConnected => base.IsConnected && _fundingUpdateConnected;
        protected override int? FundingRolloverHours => 1;

        protected override bool IsTerminalUpdateError(string errorMsg)
                => errorMsg.Contains("canceled or filled", StringComparison.OrdinalIgnoreCase);

        /// <summary>
        /// Netzwerk-Upgrade Juni 2026: Modify in eine sofort ausführbare Order (Cross statt Resting)
        /// wird von Hyperliquid abgelehnt. GTC-Modifies werden stattdessen serverseitig in ALO
        /// (Add-Liquidity-Only / Post-Only) umgewandelt, was bei kreuzendem Preis zu diesem Fehler führt.
        /// </summary>
        protected override bool IsRejectedUpdateError(string errorMsg)
                => errorMsg.Contains("would have immediately matched", StringComparison.OrdinalIgnoreCase);

        protected override void InitializeFromJob(QuantConnect.Packets.LiveNodePacket job, IDataAggregator aggregator)
        {
            // 1. Instanzen schützen: Nur erstellen, wenn sie null sind
            if (_restClient == null)
            {
                // Falls wir im Live-Modus sind, brauchen wir die Keys aus dem Job
                job.BrokerageData.TryGetValue("hyperliquid-address", out var key);
                job.BrokerageData.TryGetValue("hyperliquid-secret", out var secret);

                _restClient = new HyperLiquidRestClient(options => {
                    if (!string.IsNullOrEmpty(key) && !string.IsNullOrEmpty(secret))
                        options.ApiCredentials = new HyperLiquidCredentials(new HyperLiquidCredential(EthKeyHelper.FromPublicAddress(key), EthKeyHelper.FromPrivateKey(secret)));
                });
            }

            if (_socketClient == null)
            {
                job.BrokerageData.TryGetValue("hyperliquid-address", out var key);
                job.BrokerageData.TryGetValue("hyperliquid-secret", out var secret);
                _socketClient = new HyperLiquidSocketClient(options => {
                    if (!string.IsNullOrEmpty(key) && !string.IsNullOrEmpty(secret))
                        options.ApiCredentials = new HyperLiquidCredentials(new HyperLiquidCredential(EthKeyHelper.FromPublicAddress(key), EthKeyHelper.FromPrivateKey(secret)));
                });
            }

            if (_socketClientExData == null)
            {
                _socketClientExData = new HyperLiquidSocketClient();
            }

            // 2. User-Details schützen: Nur überschreiben, wenn der Job explizit etwas Neues liefert
            if (String.IsNullOrEmpty(_vaultAdress) && job.BrokerageData.TryGetValue("hyperliquid-vault-address", out var vault) && !string.IsNullOrEmpty(vault))
            {
                _vaultAdress = vault;
            }

            if (_isolatedMarginManager == null)
            {
                var jobIsolatedOptions = HyperliquidIsolatedMarginOptions.FromBrokerageData(job.BrokerageData);
                ConfigureIsolatedMarginManager(jobIsolatedOptions);
            }

            // 3. Basisklasse synchronisieren
            // Wir nutzen die bestehenden (oder gerade erstellten) Instanzen
            InitializeBase(
                _restClient.FuturesApi.SharedClient,
                _restClient.FuturesApi.SharedClient,
                _socketClient.FuturesApi.SharedClient,
                _socketClient.FuturesApi.SharedClient,
                _socketClient.FuturesApi.SharedClient,
                _socketClient.FuturesApi.SharedClient,
                _restClient.FuturesApi.SharedClient,
                _restClient.FuturesApi.SharedClient,
                aggregator,
                _getHoldingsFunc,
                _socketClient.FuturesApi.SharedClient
            );
        }

        private void ConfigureIsolatedMarginManager(HyperliquidIsolatedMarginOptions options)
        {
            _isolatedMarginOptions = options;
            if (!options.Enabled)
                return;

            options.Validate();
            _isolatedMarginManager = new HyperliquidIsolatedMarginManager(
                Name,
                _restClient,
                _socketClient,
                _vaultAdress,
                options);

            Log.Trace(
                $"{Name}.IsolatedMargin: Enabled=true | Target={options.TargetLeverage:F2}x | " +
                $"Min={options.MinLeverage:F2}x | Max={options.MaxLeverage:F2}x | MinDelta={options.MinDeltaUsdc:F2} USDC");
        }

        private void PopulateSPDB()
        {
            // --- Populate SPDB mit allen live HL Assets, über alle Dexs (Main + HIP-3) ---
            var result = RunSync(() => _restClient.FuturesApi.ExchangeData.GetExchangeInfoAllDexesAsync());

            if (!result.Success)
                throw new Exception($"Failed to load Hyperliquid assets: {result.Error}");

            _isolatedOnlySymbols.Clear();

            // WICHTIG: Die Summe aus szDecimals und pxDecimals ist bei HL Perps 5!
            const int HL_SUM_DECIMALS = 5;

            foreach (var dexInfo in result.Data)
            {
                bool isMainDex = dexInfo.Name == "default";

                foreach (var symbol in dexInfo.Symbols.Where(s => !s.IsDelisted))
                {
                    if (symbol.OnlyIsolated || symbol.MarginRestrictionMode != null)
                        _isolatedOnlySymbols.Add(symbol.Name);

                    // HIP-3 liefert symbol.Name bereits im Format "xyz:GOLD" (Dex-Prefix inklusive)
                    var coin = symbol.Name.Contains(':') ? symbol.Name.Split(':')[1] : symbol.Name;

                    // LEAN-Ticker: Main-Dex wie bisher "BTCUSDC", HIP-3 als "xyz.goldusdc"
                    // (Punkt-Trennzeichen konsistent mit dem Downloader-Schema)
                    var ticker = isMainDex
                        ? coin + SettleAsset
                        : $"{dexInfo.Name.ToLower()}.{coin}{SettleAsset}".ToLower();

                    var lotSize = (decimal)Math.Pow(10, -symbol.QuantityDecimals);

                    var priceDecimals = HL_SUM_DECIMALS - symbol.QuantityDecimals;

                    decimal tickSize;

                    if (priceDecimals >= 0)
                        tickSize = (decimal)Math.Pow(10, -priceDecimals);
                    else
                        tickSize = 1m;

                    var symbolProperties = new SymbolProperties(
                        description: $"Hyperliquid {symbol.Name} Perpetual",
                        quoteCurrency: SettleAsset,
                        contractMultiplier: 1m,
                        minimumPriceVariation: tickSize,
                        lotSize: lotSize,
                        // symbol.Name ist bereits im korrekten API-Format ("BTC" bzw. "xyz:GOLD")
                        // und dient als Quelle der Wahrheit für NativeTicker(), statt aus dem
                        // LEAN-Ticker-String zurückzuparsen.
                        marketTicker: symbol.Name
                    );

                    _spdb.SetEntry(Name, ticker, SecurityType.Crypto, symbolProperties);
                    _spdb.SetEntry(Name, ticker, SecurityType.CryptoFuture, symbolProperties);
                }
            }

            Log.Trace($"{Name}: Detected {_isolatedOnlySymbols.Count} isolated-only perp markets.");
        }

        #region Symbol Mapping
        protected override string NormalizeSymbol(string rawSymbol)
        {
            if (rawSymbol.Contains(':'))
            {
                var parts = rawSymbol.Split(':', 2);
                var dex = parts[0].ToLowerInvariant();
                var coin = parts[1];
                return $"{dex}.{coin}{SettleAsset}".ToLowerInvariant();
            }

            var upper = rawSymbol.ToUpperInvariant();
            return upper.EndsWith(SettleAsset) ? upper : upper + SettleAsset;
        }

        protected override string NativeTicker(Symbol symbol)
        {
            // MarketTicker aus dem SPDB ist die Quelle der Wahrheit (von PopulateSPDB befüllt) —
            // liefert für Main-Dex z.B. "BTC", für HIP-3 z.B. "xyz:GOLD". Kein String-Parsing
            // auf Basis von Ticker-Suffixen (Base Asset ist nicht immer USDC bei HIP-3).
            var props = _spdb.GetSymbolProperties(symbol.ID.Market, symbol, symbol.SecurityType, SettleAsset);
            if (props?.MarketTicker != null)
                return props.MarketTicker;

            // Fallback nur falls kein SPDB-Eintrag existiert (sollte nicht vorkommen)
            CurrencyPairUtil.DecomposeCurrencyPair(symbol, out var baseAsset, out _);
            return baseAsset;
        }

        /// <summary>
        /// Überschreibt die Basis-Implementierung, die via DecomposeCurrencyPair aus dem
        /// LEAN-Ticker-String Base/Quote ableitet — das schlägt bei HIP-3-Tickern wie
        /// "xyz.goldusdc" fehl (Punkt-Trennzeichen, kein Standard-Format).
        /// SymbolName überschreibt in SharedSymbol.GetSymbol() die formatierte Base/Quote-
        /// Kombination und liefert direkt NativeTicker() (bereits korrekt via SPDB aufgelöst,
        /// z.B. "BTC" bzw. "xyz:GOLD"). BaseAsset/QuoteAsset bleiben als grobe Platzhalter für
        /// generische Zwecke (z.B. Anzeige) gesetzt, werden aber für die tatsächliche
        /// Symbol-Formatierung nicht mehr herangezogen.
        /// </summary>
        protected override SharedSymbol GetSharedSymbol(Symbol s)
        {
            var nativeTicker = NativeTicker(s);
            var baseAsset = nativeTicker.Contains(':') ? nativeTicker.Split(':')[1] : nativeTicker;

            return new SharedSymbol(TradingMode.PerpetualLinear, baseAsset, SettleAsset, nativeTicker);
        }

        #endregion

        // Only the explicitly configured HIP-3 DEXes are queried, in addition to main.
        private IEnumerable<string?> EnumerateAccountDexes()
        {
            yield return null; // default perp DEX
            foreach (var dex in _configuredDexes)
                yield return dex;
        }

        private static ExchangeParameters ParametersForDex(string? dex)
        {
            var parameters = new ExchangeParameters();
            if (dex != null)
                parameters.AddValue(new ExchangeParameter("HyperLiquid", "dex", dex));
            return parameters;
        }

        protected override IEnumerable<ExchangeParameters> GetAccountHoldingsRequestParameterSets()
        {
            foreach (var dex in EnumerateAccountDexes())
                yield return ParametersForDex(dex);
        }

        // The startup query checks all configured DEXes. Reconcile only checks
        // DEXes of orders currently tracked by this brokerage.
        protected override IEnumerable<ExchangeParameters> GetOpenOrdersRequestParameterSets(
            IReadOnlyCollection<Symbol>? activeSymbols = null)
        {
            HashSet<string>? activeDexes = null;
            if (activeSymbols != null)
            {
                activeDexes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                foreach (var symbol in activeSymbols)
                {
                    var ticker = symbol.Value;
                    var separator = ticker.IndexOf('.');
                    activeDexes.Add(separator > 0 ? ticker.Substring(0, separator) : "");
                }
            }

            if (activeDexes == null || activeDexes.Contains(""))
                yield return OpenOrdersExchangeParameters;

            foreach (var dex in _configuredDexes)
                if (activeDexes == null || activeDexes.Contains(dex))
                    yield return ParametersForDex(dex);
        }

        public override IEnumerator<BaseData> Subscribe(SubscriptionDataConfig config, EventHandler handler)
        {
            var enumerator = base.Subscribe(config, handler);

            if (_isolatedMarginManager != null && config?.Symbol != null)
            {
                try
                {
                    var nativeTicker = NativeTicker(config.Symbol);
                    _isolatedMarginManager.AddConnectedSymbol(nativeTicker);
                }
                catch
                {
                    // Symbol is not registered in Hyperliquid SPDB; ignore.
                }
            }

            return enumerator;
        }

        public override void Unsubscribe(SubscriptionDataConfig config)
        {
            if (_isolatedMarginManager != null && config != null && config.Symbol != null)
            {
                try
                {
                    var nativeTicker = NativeTicker(config.Symbol);
                    _isolatedMarginManager.RemoveConnectedSymbol(nativeTicker);
                }
                catch
                {
                    // Symbol is not registered in Hyperliquid SPDB; ignore.
                }
            }

            base.Unsubscribe(config!);
        }

        #region Connect
        public override void Connect()
        {
            lock (_fundingUpdateLock)
            {
                if (_fundingUpdateSubscription == null && _socketClient != null)
                {
                    _subRateGate.WaitToProceed();
                    DateTime connectTime = StartTime;

                    var sub = RunSync(() =>
                            _socketClient.FuturesApi.Account.SubscribeToUserFundingUpdatesAsync(null,
                            update =>
                            {
                                if (update?.Data == null) return;

                                foreach (var fundingsRecord in update.Data.Where(f => f != null && (f.Timestamp ?? DateTime.MinValue) > connectTime))
                                {
                                    if (_algorithm?.Portfolio?.CashBook != null)
                                    {
                                        _algorithm.Portfolio.CashBook[SettleAsset].AddAmount(fundingsRecord.Usdc);
                                        OnMessage(new FundingBrokerageMessageEvent(SettleAsset, fundingsRecord.Usdc));
                                    }

                                }
                                if (update.Data.Any())
                                {
                                    DateTime timeStamp = update.Data.Max(f => f?.Timestamp ?? DateTime.MinValue);
                                    if (timeStamp > connectTime)
                                    {
                                        connectTime = timeStamp;
                                    }
                                }
                            }));

                    SetupSubscriptionEvents(
                                    sub?.Success ?? false,
                                    sub?.Data,
                                    (state) => { _fundingUpdateConnected = state; },
                                    "Funding updates",
                                    "Funding updates subscription failed",
                                    sub?.Error?.ToString()
                                );

                    if (sub?.Success ?? false)
                    {
                        _fundingUpdateSubscription = sub.Data;
                    }

                }
            }
            base.Connect();
            _isolatedMarginManager?.Start();
        }

        public override void Disconnect()
        {
            _isolatedMarginManager?.Stop();
            RunSync(() => _fundingUpdateSubscription?.CloseAsync() ?? Task.CompletedTask);
            _socketClientExData?.Dispose();
            base.Disconnect();
        }
        #endregion


        // A unified/portfolio account exposes its collateral in spot state; subtract
        // unrealized perp PnL from each configured USDC DEX once to avoid double counting
        // it together with LEAN's holdings PnL.
        private bool TryGetAccountUnrealizedPnl(out decimal unrealizedPnl)
        {
            unrealizedPnl = 0m;
            foreach (var dex in EnumerateAccountDexes())
            {
                var account = RunSync(() => _restClient.FuturesApi.Account.GetAccountInfoAsync(dex: dex));
                if (!account.Success || account.Data == null)
                {
                    Log.Error($"{Name}: Cash GetAccountInfoAsync (dex={dex ?? "default"}) failed: {account.Error}");
                    unrealizedPnl = 0m;
                    return false;
                }

                unrealizedPnl += account.Data.Positions.Sum(p => p.Position?.UnrealizedPnl ?? 0m);
            }
            return true;
        }

        public override List<CashAmount> GetCashBalance()
        {
            var balancesResult = RunSync(() => _restClient.SpotApi.Account.GetBalancesAsync());
            if (!balancesResult.Success || balancesResult.Data == null)
            {
                Log.Error($"Cash GetBalancesAsync: {balancesResult.Error?.Message}");
                return [];
            }

            var balances = balancesResult.Data;

            if (balances.PortfolioMarginEnabled == true)
            {
                var result = balances.Balances
                    .Where(b => b.Total > 0 && (b.Asset == SettleAsset || (b.Ltv ?? 0m) > 0))
                    .Select(b => b.Asset == SettleAsset
                        ? new CashAmount(b.Total, SettleAsset)
                        : new CashAmount(b.Total * (b.Ltv ?? 0m), b.Asset))
                    .ToList();

                if (result.Count == 0)
                    return [];

                if (!TryGetAccountUnrealizedPnl(out var pnl))
                    return [];

                var usdcIndex = result.FindIndex(x => x.Currency == SettleAsset);
                if (usdcIndex >= 0)
                    result[usdcIndex] = new CashAmount(result[usdcIndex].Amount - pnl, SettleAsset);

                return result;
            }

            // Fallback: normaler Account
            var usdcValue = balances.Balances.FirstOrDefault(x => x.Asset == SettleAsset);
            if (usdcValue == null)
                return [];

            if (!TryGetAccountUnrealizedPnl(out var totalPnl))
                return [];

            decimal cashBalance = usdcValue.Total - totalPnl;

            return [new CashAmount(cashBalance, SettleAsset)];
        }

        protected override async Task<WebSocketResult<UpdateSubscription>> CreateFundingSubscriptionAsync(
            string nativeTicker, Symbol symbol, Func<DateTime, decimal?, DateTime?, (bool ShouldEmit, bool IsFirstTick)> onFundingRate)
        {
            _subRateGate.WaitToProceed();
            return await _socketClientExData.FuturesApi.ExchangeData.SubscribeToSymbolUpdatesAsync(
                nativeTicker, data =>
                {
                    var now = data.DataTime ?? data.ReceiveTime;
                    var tickerData = data.Data;

                    var (shouldEmit, isFirstTick) = onFundingRate(now, tickerData.FundingRate ?? 0, null);

                    // SPDB-Tick-Size-Fix läuft:
                    //  - einmalig beim allerersten Tick nach Subscribe (isFirstTick) — schließt
                    //    die Lücke zwischen Warmup-Ende und dem nächsten stündlichen Rollover,
                    //    in der PopulateSPDB()'s statischer Tick-Size-Wert aktiv war/ist, und
                    //  - weiterhin bei jedem Funding-Rollover (shouldEmit), wie bisher.
                    // Kein zusätzlicher Lookup pro Tick: isFirstTick wird von der Basisklasse
                    // ohnehin schon berechnet (_lastFundingState), hier nur durchgereicht.
                    if (!shouldEmit && !isFirstTick) return;

                    var oraclePrice = tickerData.OraclePrice ?? tickerData.MarkPrice;
                    if (oraclePrice > 0)
                        UpdateSpdb(symbol, oraclePrice);
                });
        }

        private void UpdateSpdb(Symbol symbol, decimal oraclePrice)
        {
            var exponent = (int)Math.Floor(Math.Log10((double)oraclePrice));
            var decimalPlaces = Math.Max(0, Math.Min(6, 5 - (exponent + 1)));
            decimal tickSize = (decimal)Math.Pow(10, -decimalPlaces);

            var props = _spdb.GetSymbolProperties(symbol.ID.Market, symbol, symbol.SecurityType, SettleAsset);

            if (props != null && props.MinimumPriceVariation == tickSize) return;

            var newProps = new SymbolProperties(
                props?.Description ?? $"Hyperliquid {symbol.Value} Perpetual",
                props?.QuoteCurrency ?? SettleAsset,
                props?.ContractMultiplier ?? 1m,
                tickSize,
                props?.LotSize ?? (decimal)Math.Pow(10, -6),
                props?.MarketTicker ?? symbol.Value
            );
            _spdb.SetEntry(symbol.ID.Market, symbol.Value, symbol.SecurityType, newProps);

            if (_algorithm.Securities.ContainsKey(symbol))
            {
                var method = typeof(Security).GetMethod("UpdateSymbolProperties",
                    BindingFlags.NonPublic | BindingFlags.Instance);

                if (method != null)
                    method.Invoke(_algorithm.Securities[symbol], [newProps]);
                else
                    Log.Error($"{Name}: UpdateSymbolProperties method not found on Security — LEAN API may have changed");
            }

            Log.Trace($"{Name}: SPDB Fix for {symbol.Value} - TickSize: {tickSize} (Price: {oraclePrice})");
        }
        /*
        protected override ExchangeParameters GetPlaceFuturesOrderExchangeParameters(Symbol symbol, SharedOrderSide side, SharedPositionSide? positionSide)
        {
            var parameters = base.GetPlaceFuturesOrderExchangeParameters(symbol, side, positionSide);
            if (!String.IsNullOrEmpty(_vaultAdress))
                parameters.AddValue(new ExchangeParameter("Hyperliquid", "vaultAddress", _vaultAdress));
            return parameters;
        }*/

        protected override string GenerateClientId(int _)
        {
            return _restClient.FuturesApi.SharedClient.GenerateClientOrderId();
        }


        /// <summary>
        /// HyperLiquid.Net implements market orders as slippage-limited IOC orders and
        /// requires a positive reference price even when the caller uses MarketOrder.
        /// Use the executable book side when available, otherwise LEAN's security price.
        /// </summary>
        protected override decimal? GetMarketOrderReferencePrice(Order order)
        {
            if (_quoteCache.TryGetValue(order.Symbol, out var quote))
            {
                var bookPrice = order.Quantity > 0m ? quote.Ask : quote.Bid;
                if (bookPrice > 0m)
                    return bookPrice;
            }

            var securityPrice = _algorithm.Securities[order.Symbol].Price;
            return securityPrice > 0m ? securityPrice : null;
        }

        protected override Task<HttpResult<SharedId>> ExecutePlaceOrderAsync(PlaceFuturesOrderRequest request)
            => PlaceHyperliquidOrderAsync(request, postOnly: false);

        /// <summary>Hyperliquid: Post-Only = TimeInForce.PostOnly (ALO) statt Shared-LimitMaker.</summary>
        protected override Task<HttpResult<SharedId>> ExecutePostOnlyOrderAsync(PlaceFuturesOrderRequest request)
            => PlaceHyperliquidOrderAsync(request, postOnly: true);

        // Hyperliquid-Text bei ALO-Ablehnung: "Post only order would have immediately matched, bbo was ...";
        // Status-Name im Order-Stream: "badAloPx". Beides wird erkannt.
        protected override bool IsPostOnlyRejectedError(string errorMsg)
            => errorMsg.Contains("would have immediately matched", StringComparison.OrdinalIgnoreCase)
               || errorMsg.Contains("badAlo", StringComparison.OrdinalIgnoreCase);

        private async Task<HttpResult<SharedId>> PlaceHyperliquidOrderAsync(PlaceFuturesOrderRequest request, bool postOnly)
        {
            if (request.Symbol == null)
            {
                Log.Error($"{Name}.PlaceOrder error: symbol not provided");
                return new HttpResult<SharedId>(Name, null, ArgumentError.Missing("Symbol"));
            }

            if (request.Price is not > 0m)
            {
                Log.Error($"{Name}.PlaceOrder error: missing or invalid reference price for {request.Symbol.SymbolName ?? request.Symbol.BaseAsset} ({request.OrderType}); refusing to submit price 0.");
                return new HttpResult<SharedId>(Name, null, ArgumentError.Missing("Price"));
            }

            var res = await _socketClient.FuturesApi.Trading.PlaceOrderAsync(
                symbol: request.Symbol.SymbolName ?? request.Symbol.BaseAsset,
                side: request.Side == SharedOrderSide.Buy ? OrderSide.Buy : OrderSide.Sell,
                orderType: request.OrderType == SharedOrderType.Limit ? HyperLiquid.Net.Enums.OrderType.Limit : HyperLiquid.Net.Enums.OrderType.Market,
                quantity: request.Quantity?.QuantityInBaseAsset ?? 0m,
                price: request.Price.Value,
                clientOrderId: request.ClientOrderId,
                timeInForce: request.OrderType == SharedOrderType.Market
                    ? HyperLiquid.Net.Enums.TimeInForce.ImmediateOrCancel
                    : postOnly
                        ? HyperLiquid.Net.Enums.TimeInForce.PostOnly
                        : HyperLiquid.Net.Enums.TimeInForce.GoodTillCanceled,
                reduceOnly: request.ReduceOnly,
                vaultAddress: _vaultAdress);

            if (!res.Success)
            {
                Log.Error($"{Name}.PlaceOrder error: {res.Error} | " +
                          $"Price: {request.Price ?? 0m} | " +
                          $"OriginalData : {res.OriginalData}");

                return new HttpResult<SharedId>(Name, null, res.Error);
            }

            return new HttpResult<SharedId>(Name, new SharedId(res.Data.OrderId.ToString()), null);
        }

        protected override async Task<HttpResult<SharedId>> ExecuteUpdateOrderAsync(Order order, decimal price, decimal? quantity)
        {
            if (!quantity.HasValue)
            {
                Log.Error($"{Name}.Update error: quantity not provided");
                return new HttpResult<SharedId>(Name, null, ArgumentError.Missing("Quantity"));
            }

            var ticker = NativeTicker(order.Symbol);
            OrderSide side = quantity > 0 ? OrderSide.Buy : OrderSide.Sell;

            var activeExchangeId = order.BrokerId.Last();

            // Hyperliquid legt bei jedem Modify eine NEUE Order mit neuer oid an. Die cloid wird nur
            // übernommen, wenn sie im Modify als "c" mitgeschickt wird (newClientOrderId) - sonst hat
            // die neue Order keine cloid (Order-Update und Fill kommen mit ClientOrderId='' zurück).
            // Muster wie bei Bitget: neue ClientId erzeugen und als Alias auf denselben State
            // registrieren, damit Updates/Fills der neuen Order wieder zugeordnet werden.
            // HL erwartet "0x" + 32 Hex-Zeichen und liefert die cloid so zurück. HyperLiquid.Net
            // ergänzt das Präfix nur beim Platzieren, NICHT beim Modify - deshalb hier selbst.
            var newClientOrderId = GenerateClientId(order.Id);

            if (_orderStateManager.TryGetByExchangeId(activeExchangeId, out var state))
            {
                _orderStateManager.TryAdd(newClientOrderId, state);
            }
            else
            {
                Log.Error($"{Name}.Update error: old state missing for brokerId {activeExchangeId}");
                return new HttpResult<SharedId>(Name, null, new InvalidOperationError("old state missing"));
            }

            var res = await _socketClient.FuturesApi.Trading.EditOrderAsync(
                          symbol: ticker,
                          orderId: long.Parse(activeExchangeId),
                          clientOrderId: null,
                          side: side,
                          orderType: order.Type == QuantConnect.Orders.OrderType.Limit
                              ? HyperLiquid.Net.Enums.OrderType.Limit
                              : HyperLiquid.Net.Enums.OrderType.Market,
                          quantity: Math.Abs(quantity.Value),
                          price: price,
                          timeInForce: HyperLiquid.Net.Enums.TimeInForce.GoodTillCanceled,
                          newClientOrderId: newClientOrderId,
                          vaultAddress: _vaultAdress);

            if (!res.Success)
            {
                _orderStateManager.RemoveAlias(newClientOrderId);

                Log.Error($"{Name}.Update error: {res.Error} | Ticker: {ticker} | Price: {price}");
                return new HttpResult<SharedId>(Name, null, res.Error);
            }

            return new HttpResult<SharedId>(Name, null, null);
        }


        protected override async Task<HttpResult<SharedId>> ExecuteCancelOrderAsync(CxCancelOrderRequest request)
        {
            if (request == null)
                throw new ArgumentNullException("request");

            if (request.Symbol == null)
                throw new ArgumentNullException("request.Symbol");

            var res = await _socketClient.FuturesApi.Trading.CancelOrderAsync(
                symbol: request.Symbol.SymbolName ?? request.Symbol.BaseAsset,
                orderId: long.Parse(request.OrderId),
                vaultAddress: _vaultAdress,
                fast: true);

            if (!res.Success)
            {
                Log.Error($"{Name}.Cancel-Error: {res.Error}");

                return new HttpResult<SharedId>(Name, null, res.Error);
            }

            return new HttpResult<SharedId>(
                    Name,
                    new SharedId(request.OrderId.ToString()),
                    null
                );
        }

    }
}