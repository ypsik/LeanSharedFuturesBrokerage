using CryptoExchange.Net.Objects.Sockets;
using HyperLiquid.Net.Clients;
using HyperLiquid.Net.Enums;
using HyperLiquid.Net.Objects.Models;
using QuantConnect.Logging;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.Common
{
    public sealed class HyperliquidIsolatedMarginManager
    {
        private readonly string _brokerageName;
        private readonly HyperLiquidRestClient _restClient;
        private readonly HyperLiquidSocketClient _socketClient;
        private readonly string? _vaultAddress;
        private readonly HyperliquidIsolatedMarginOptions _options;

        private readonly ConcurrentDictionary<string, int> _connectedSymbolRefCounts = new(StringComparer.OrdinalIgnoreCase);
        private readonly ConcurrentDictionary<string, byte> _activeIsolatedSymbols = new(StringComparer.OrdinalIgnoreCase);
        private readonly ConcurrentDictionary<string, DateTime> _cooldownUntilUtc = new(StringComparer.OrdinalIgnoreCase);
        private readonly ConcurrentDictionary<string, UpdateSubscription> _dexSubscriptions = new(StringComparer.OrdinalIgnoreCase);
        private readonly ConcurrentDictionary<string, byte> _subscribingDexes = new(StringComparer.OrdinalIgnoreCase);

        private readonly SemaphoreSlim _rebalanceGate = new(1, 1);
        private readonly object _lifecycleLock = new();

        private CancellationTokenSource? _cts;
        private Task? _pollTask;
        private volatile bool _started;

        public HyperliquidIsolatedMarginManager(
            string brokerageName,
            HyperLiquidRestClient restClient,
            HyperLiquidSocketClient socketClient,
            string? vaultAddress,
            HyperliquidIsolatedMarginOptions options)
        {
            _brokerageName = brokerageName;
            _restClient = restClient;
            _socketClient = socketClient;
            _vaultAddress = vaultAddress;
            _options = options;
        }

        public void AddConnectedSymbol(string nativeTicker)
        {
            if (string.IsNullOrWhiteSpace(nativeTicker))
                return;

            var normalized = nativeTicker.Trim();
            int newCount = _connectedSymbolRefCounts.AddOrUpdate(normalized, 1, (_, current) => current + 1);

            if (newCount == 1 && _started)
            {
                var dex = ExtractDex(normalized);
                var ct = _cts?.Token ?? CancellationToken.None;
                if (!ct.IsCancellationRequested)
                {
                    _ = Task.Run(() => EnsureDexSubscribedAndScanAsync(dex, ct), ct);
                }
            }
        }

        public void RemoveConnectedSymbol(string nativeTicker)
        {
            if (string.IsNullOrWhiteSpace(nativeTicker))
                return;

            var normalized = nativeTicker.Trim();
            while (true)
            {
                if (!_connectedSymbolRefCounts.TryGetValue(normalized, out var current))
                    return;

                if (current <= 1)
                {
                    if (_connectedSymbolRefCounts.TryRemove(new KeyValuePair<string, int>(normalized, current)))
                    {
                        _activeIsolatedSymbols.TryRemove(normalized, out _);
                        return;
                    }
                }
                else
                {
                    if (_connectedSymbolRefCounts.TryUpdate(normalized, current - 1, current))
                        return;
                }
            }
        }

        public void Start()
        {
            CancellationToken ct;
            string?[] initialDexes;

            lock (_lifecycleLock)
            {
                if (_started)
                    return;

                _started = true;
                _cts = new CancellationTokenSource();
                ct = _cts.Token;
                initialDexes = GetConnectedDexes();
                _pollTask = Task.Run(() => SafetyPollLoopAsync(ct));
            }

            foreach (var dex in initialDexes)
            {
                var capturedDex = dex;
                _ = Task.Run(() => EnsureDexSubscribedAndScanAsync(capturedDex, ct), ct);
            }
        }

        public void Stop()
        {
            CancellationTokenSource? ctsToDispose;
            Task? pollTask;
            List<UpdateSubscription> subscriptionsToClose;

            lock (_lifecycleLock)
            {
                if (!_started && _cts == null)
                    return;

                _started = false;
                ctsToDispose = _cts;
                pollTask = _pollTask;
                _cts = null;
                _pollTask = null;

                subscriptionsToClose = _dexSubscriptions.Values.ToList();
                _dexSubscriptions.Clear();
                _subscribingDexes.Clear();
            }

            if (ctsToDispose != null)
            {
                try { ctsToDispose.Cancel(); }
                catch { /* ignore */ }
            }

            foreach (var sub in subscriptionsToClose)
            {
                try { sub.CloseAsync().GetAwaiter().GetResult(); }
                catch (Exception ex)
                {
                    Log.Error($"{_brokerageName}.IsolatedMargin: Failed to close WS subscription: {ex.Message}");
                }
            }

            if (ctsToDispose != null)
            {
                if (pollTask != null)
                {
                    pollTask.ContinueWith(_ => ctsToDispose.Dispose(), TaskScheduler.Default);
                }
                else
                {
                    ctsToDispose.Dispose();
                }
            }
        }

        private string?[] GetConnectedDexes()
        {
            return _connectedSymbolRefCounts.Keys
                .Select(ExtractDex)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToArray();
        }

        private static string? ExtractDex(string nativeTicker)
        {
            int colonIdx = nativeTicker.IndexOf(':');
            if (colonIdx <= 0)
                return null;

            return nativeTicker.Substring(0, colonIdx).ToLowerInvariant();
        }

        private static bool IsSameDex(string? a, string? b)
            => string.Equals(a, b, StringComparison.OrdinalIgnoreCase);

        private async Task EnsureDexSubscribedAndScanAsync(string? dex, CancellationToken ct)
        {
            if (ct.IsCancellationRequested || !_started)
                return;

            await EnsureDexSubscribedAsync(dex, ct).ConfigureAwait(false);
            await ScanDexAsync(dex, ct).ConfigureAwait(false);
        }

        private async Task EnsureDexSubscribedAsync(string? dex, CancellationToken ct)
        {
            var dexKey = dex ?? "default";
            if (_dexSubscriptions.ContainsKey(dexKey) || !_subscribingDexes.TryAdd(dexKey, 0))
                return;

            try
            {
                var sub = await _socketClient.FuturesApi.Trading.SubscribeToBalanceAndPositionUpdatesAsync(
                    address: null,
                    dex: dex,
                    onMessage: evt =>
                    {
                        var positions = evt?.Data?.Data?.AssetPositions;
                        if (positions != null && !ct.IsCancellationRequested && _started)
                        {
                            _ = ProcessPositionsSafeAsync(dex, positions, ct);
                        }
                    },
                    ct: ct).ConfigureAwait(false);

                if (sub.Success && sub.Data != null)
                {
                    if (!_started || ct.IsCancellationRequested)
                    {
                        await sub.Data.CloseAsync().ConfigureAwait(false);
                        return;
                    }

                    _dexSubscriptions[dexKey] = sub.Data;
                    Log.Trace($"{_brokerageName}.IsolatedMargin: Subscribed to position updates for dex={dexKey}.");
                }
                else
                {
                    Log.Error($"{_brokerageName}.IsolatedMargin: SubscribeToBalanceAndPositionUpdatesAsync (dex={dexKey}) failed: {sub.Error}");
                }
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // shutting down
            }
            catch (Exception ex)
            {
                Log.Error($"{_brokerageName}.IsolatedMargin: WS subscription exception (dex={dexKey}): {ex.Message}");
            }
            finally
            {
                _subscribingDexes.TryRemove(dexKey, out _);
            }
        }

        private async Task ScanDexAsync(string? dex, CancellationToken ct)
        {
            if (ct.IsCancellationRequested || !_started)
                return;

            try
            {
                var res = await _restClient.FuturesApi.Account.GetAccountInfoAsync(dex: dex, ct: ct).ConfigureAwait(false);
                if (!res.Success || res.Data?.Positions == null)
                {
                    Log.Error($"{_brokerageName}.IsolatedMargin: GetAccountInfoAsync (dex={dex ?? "default"}) failed: {res.Error}");
                    return;
                }

                await ProcessPositionsAsync(dex, res.Data.Positions, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // shutting down
            }
            catch (Exception ex)
            {
                Log.Error($"{_brokerageName}.IsolatedMargin: ScanDex exception (dex={dex ?? "default"}): {ex.Message}");
            }
        }

        private async Task SafetyPollLoopAsync(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                var delay = _activeIsolatedSymbols.IsEmpty
                    ? _options.IdlePollInterval
                    : _options.ActivePollInterval;

                try
                {
                    await Task.Delay(delay, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                var dexes = GetConnectedDexes();
                foreach (var dex in dexes)
                {
                    if (ct.IsCancellationRequested)
                        break;

                    await EnsureDexSubscribedAsync(dex, ct).ConfigureAwait(false);
                    await ScanDexAsync(dex, ct).ConfigureAwait(false);
                }
            }
        }

        private async Task ProcessPositionsSafeAsync(string? dex, IEnumerable<HyperLiquidPosition> positions, CancellationToken ct)
        {
            try
            {
                await ProcessPositionsAsync(dex, positions, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // shutting down
            }
            catch (Exception ex)
            {
                Log.Error($"{_brokerageName}.IsolatedMargin: ProcessPositions exception (dex={dex ?? "default"}): {ex.Message}");
            }
        }

        private async Task ProcessPositionsAsync(string? dex, IEnumerable<HyperLiquidPosition> positions, CancellationToken ct)
        {
            await _rebalanceGate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                var connectedOnDex = _connectedSymbolRefCounts.Keys
                    .Where(sym => IsSameDex(ExtractDex(sym), dex))
                    .ToHashSet(StringComparer.OrdinalIgnoreCase);

                if (connectedOnDex.Count == 0)
                    return;

                var openIsolatedOnDex = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

                foreach (var pos in positions)
                {
                    var info = pos?.Position;
                    if (info == null || string.IsNullOrWhiteSpace(info.Symbol))
                        continue;

                    // Only track/manage symbols explicitly connected via Subscribe().
                    if (!_connectedSymbolRefCounts.ContainsKey(info.Symbol))
                        continue;

                    bool isIsolated = info.Leverage?.MarginType == MarginType.Isolated;
                    decimal qty = info.PositionQuantity ?? 0m;
                    if (isIsolated && qty != 0m)
                        openIsolatedOnDex.Add(info.Symbol);

                    var snapshot = new IsolatedMarginSnapshot(
                        Symbol: info.Symbol,
                        IsIsolated: isIsolated,
                        PositionQuantity: qty,
                        PositionValue: info.PositionValue ?? 0m,
                        MarginUsed: info.MarginUsed ?? 0m,
                        ConfiguredLeverage: info.Leverage?.Value ?? 0,
                        MaxLeverage: info.MaxLeverage);

                    var decision = IsolatedMarginEvaluator.Evaluate(snapshot, _options);
                    if (decision.Action == IsolatedMarginAction.None)
                        continue;

                    if (decision.DeltaNtli == 0L)
                        continue;

                    var now = DateTime.UtcNow;
                    if (_cooldownUntilUtc.TryGetValue(info.Symbol, out var until) && now < until)
                        continue;

                    if (decision.ClampedToLeverageFloor)
                    {
                        Log.Trace(
                            $"{_brokerageName}.IsolatedMargin: WARN {info.Symbol} removal clamped to configured leverage floor " +
                            $"({snapshot.ConfiguredLeverage}x < target {_options.TargetLeverage:F2}x).");
                    }

                    // HyperLiquid.Net 5.14.0 forwards updateValue unscaled as Hyperliquid's `ntli` (1e6 USDC units).
                    decimal ntliParam = decision.DeltaNtli;
                    var res = await _restClient.FuturesApi.Trading.UpdateIsolatedMarginAsync(
                        symbol: info.Symbol,
                        updateValue: ntliParam,
                        vaultAddress: _vaultAddress,
                        ct: ct).ConfigureAwait(false);

                    if (res.Success)
                    {
                        _cooldownUntilUtc[info.Symbol] = DateTime.UtcNow + _options.SuccessCooldown;
                        Log.Trace(
                            $"{_brokerageName}.IsolatedMargin: {decision.Action} {info.Symbol} | " +
                            $"EffLev={decision.EffectiveLeverage:F2}x -> Target={_options.TargetLeverage:F2}x | " +
                            $"PosVal={snapshot.PositionValue:F2} | MarginUsed={snapshot.MarginUsed:F2} | " +
                            $"DeltaUsdc={decision.DeltaUsdc:+0.00;-0.00} | DeltaNtli={decision.DeltaNtli} | " +
                            $"Reason={decision.Reason}");
                    }
                    else
                    {
                        _cooldownUntilUtc[info.Symbol] = DateTime.UtcNow + _options.ErrorCooldown;
                        Log.Error(
                            $"{_brokerageName}.IsolatedMargin: UpdateIsolatedMarginAsync failed for {info.Symbol} " +
                            $"(DeltaUsdc={decision.DeltaUsdc:+0.00;-0.00}, DeltaNtli={decision.DeltaNtli}): " +
                            $"{res.Error} | OriginalData: {res.OriginalData}");
                    }
                }

                // Keep active isolated set synchronized for connected symbols on this DEX.
                foreach (var sym in connectedOnDex)
                {
                    if (openIsolatedOnDex.Contains(sym))
                        _activeIsolatedSymbols[sym] = 0;
                    else
                        _activeIsolatedSymbols.TryRemove(sym, out _);
                }
            }
            finally
            {
                _rebalanceGate.Release();
            }
        }
    }
}
