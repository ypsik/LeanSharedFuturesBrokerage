using System;

namespace SilverQuant.Lean.Brokerages.Futures.Shared.Common
{
    public enum IsolatedMarginAction
    {
        None,
        AddMargin,
        RemoveMargin
    }

    public readonly record struct IsolatedMarginSnapshot(
        string Symbol,
        bool IsIsolated,
        decimal PositionQuantity,
        decimal PositionValue,
        decimal MarginUsed,
        int ConfiguredLeverage,
        int MaxLeverage);

    public readonly record struct IsolatedMarginDecision(
        IsolatedMarginAction Action,
        decimal DeltaUsdc,
        decimal EffectiveLeverage,
        bool ClampedToLeverageFloor,
        string Reason)
    {
        // HyperLiquid.Net 5.14.0 forwards updateValue unscaled as Hyperliquid's `ntli` (1e6 USDC units).
        public long DeltaNtli => (long)decimal.Truncate(DeltaUsdc * 1_000_000m);
    }

    public static class IsolatedMarginEvaluator
    {
        private const decimal InitialMarginFloorBuffer = 1.01m;

        public static IsolatedMarginDecision Evaluate(
            IsolatedMarginSnapshot snapshot,
            HyperliquidIsolatedMarginOptions options)
        {
            if (!options.Enabled)
                return new IsolatedMarginDecision(IsolatedMarginAction.None, 0m, 0m, false, "disabled");

            if (!snapshot.IsIsolated)
                return new IsolatedMarginDecision(IsolatedMarginAction.None, 0m, 0m, false, "not isolated");

            if (snapshot.PositionQuantity == 0m)
                return new IsolatedMarginDecision(IsolatedMarginAction.None, 0m, 0m, false, "flat");

            decimal notional = Math.Abs(snapshot.PositionValue);
            if (notional <= 0m || snapshot.MarginUsed <= 0m)
                return new IsolatedMarginDecision(IsolatedMarginAction.None, 0m, 0m, false, "invalid notional or margin");

            decimal effectiveLeverage = notional / snapshot.MarginUsed;
            decimal targetMargin = notional / options.TargetLeverage;

            if (effectiveLeverage >= options.MaxLeverage)
            {
                decimal rawDelta = targetMargin - snapshot.MarginUsed;
                decimal delta = Math.Round(rawDelta, 2, MidpointRounding.ToZero);
                if (delta < options.MinDeltaUsdc || delta <= 0m)
                    return new IsolatedMarginDecision(IsolatedMarginAction.None, 0m, effectiveLeverage, false, "delta below min threshold");

                return new IsolatedMarginDecision(
                    IsolatedMarginAction.AddMargin,
                    delta,
                    effectiveLeverage,
                    false,
                    $"effective leverage {effectiveLeverage:F2}x >= max {options.MaxLeverage:F2}x");
            }

            if (effectiveLeverage <= options.MinLeverage)
            {
                bool clamped = false;
                decimal effectiveTargetMargin = targetMargin;

                if (snapshot.ConfiguredLeverage > 0)
                {
                    decimal floorMargin = (notional / snapshot.ConfiguredLeverage) * InitialMarginFloorBuffer;
                    if (effectiveTargetMargin < floorMargin)
                    {
                        effectiveTargetMargin = floorMargin;
                        clamped = true;
                    }
                }

                decimal rawDelta = effectiveTargetMargin - snapshot.MarginUsed;
                if (rawDelta >= 0m)
                    return new IsolatedMarginDecision(IsolatedMarginAction.None, 0m, effectiveLeverage, clamped, "already at or below floor");

                decimal delta = Math.Round(rawDelta, 2, MidpointRounding.ToZero);
                if (Math.Abs(delta) < options.MinDeltaUsdc || delta >= 0m)
                    return new IsolatedMarginDecision(IsolatedMarginAction.None, 0m, effectiveLeverage, clamped, "delta below min threshold");

                return new IsolatedMarginDecision(
                    IsolatedMarginAction.RemoveMargin,
                    delta,
                    effectiveLeverage,
                    clamped,
                    clamped
                        ? $"effective leverage {effectiveLeverage:F2}x <= min {options.MinLeverage:F2}x (clamped to {snapshot.ConfiguredLeverage}x floor)"
                        : $"effective leverage {effectiveLeverage:F2}x <= min {options.MinLeverage:F2}x");
            }

            return new IsolatedMarginDecision(IsolatedMarginAction.None, 0m, effectiveLeverage, false, "within target band");
        }
    }
}
