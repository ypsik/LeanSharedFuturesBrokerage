using System;
using System.Collections.Generic;
using System.Globalization;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.Common
{
    public sealed class HyperliquidIsolatedMarginOptions
    {
        public bool Enabled { get; init; } = false;
        public decimal TargetLeverage { get; init; } = 10m;
        public decimal MaxLeverage { get; init; } = 12m;
        public decimal MinLeverage { get; init; } = 8m;
        public decimal MinDeltaUsdc { get; init; } = 1m;
        public TimeSpan ActivePollInterval { get; init; } = TimeSpan.FromSeconds(10);
        public TimeSpan IdlePollInterval { get; init; } = TimeSpan.FromSeconds(30);
        public TimeSpan SuccessCooldown { get; init; } = TimeSpan.FromSeconds(10);
        public TimeSpan ErrorCooldown { get; init; } = TimeSpan.FromSeconds(30);

        public static HyperliquidIsolatedMarginOptions FromBrokerageData(IDictionary<string, string>? data)
        {
            if (data == null)
                return new HyperliquidIsolatedMarginOptions();

            bool enabled = false;
            if (data.TryGetValue("hyperliquid-isolated-margin-enabled", out var enabledRaw)
                && !string.IsNullOrWhiteSpace(enabledRaw))
            {
                bool.TryParse(enabledRaw.Trim(), out enabled);
            }

            decimal targetLeverage = 10m;
            if (data.TryGetValue("hyperliquid-isolated-target-leverage", out var targetRaw)
                && decimal.TryParse(targetRaw?.Trim(), NumberStyles.Number, CultureInfo.InvariantCulture, out var parsedTarget))
            {
                targetLeverage = parsedTarget;
            }

            decimal maxLeverage = targetLeverage * 1.2m;
            if (data.TryGetValue("hyperliquid-isolated-max-leverage", out var maxRaw)
                && !string.IsNullOrWhiteSpace(maxRaw)
                && decimal.TryParse(maxRaw.Trim(), NumberStyles.Number, CultureInfo.InvariantCulture, out var parsedMax))
            {
                maxLeverage = parsedMax;
            }

            decimal minLeverage = targetLeverage * 0.8m;
            if (data.TryGetValue("hyperliquid-isolated-min-leverage", out var minRaw)
                && !string.IsNullOrWhiteSpace(minRaw)
                && decimal.TryParse(minRaw.Trim(), NumberStyles.Number, CultureInfo.InvariantCulture, out var parsedMin))
            {
                minLeverage = parsedMin;
            }

            decimal minDeltaUsdc = 1m;
            if (data.TryGetValue("hyperliquid-isolated-min-delta-usdc", out var minDeltaRaw)
                && !string.IsNullOrWhiteSpace(minDeltaRaw)
                && decimal.TryParse(minDeltaRaw.Trim(), NumberStyles.Number, CultureInfo.InvariantCulture, out var parsedMinDelta))
            {
                minDeltaUsdc = parsedMinDelta;
            }

            return new HyperliquidIsolatedMarginOptions
            {
                Enabled = enabled,
                TargetLeverage = targetLeverage,
                MaxLeverage = maxLeverage,
                MinLeverage = minLeverage,
                MinDeltaUsdc = minDeltaUsdc
            };
        }

        public void Validate()
        {
            if (TargetLeverage <= 0m)
                throw new ArgumentException($"hyperliquid-isolated-target-leverage must be > 0 (got {TargetLeverage}).");

            if (MinLeverage <= 0m || MinLeverage >= TargetLeverage)
                throw new ArgumentException($"hyperliquid-isolated-min-leverage must satisfy 0 < min < target (got min={MinLeverage}, target={TargetLeverage}).");

            if (MaxLeverage <= TargetLeverage)
                throw new ArgumentException($"hyperliquid-isolated-max-leverage must satisfy max > target (got max={MaxLeverage}, target={TargetLeverage}).");

            if (MinDeltaUsdc < 0m)
                throw new ArgumentException($"hyperliquid-isolated-min-delta-usdc must be >= 0 (got {MinDeltaUsdc}).");
        }
    }
}
