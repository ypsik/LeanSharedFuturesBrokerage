namespace SilverQuant.Lean.Brokerages.Futures.Shared.Common
{
    internal static class FillCostAccounting
    {
        // A cumulative average only determines the incremental execution price when
        // the cost of the previously booked quantity is known. After a restart (or
        // a payload without AveragePrice), use the reported average as an estimate
        // for this delta, then let the caller store the new cumulative baseline.
        internal static decimal GetDeltaCost(decimal previousQuantity, decimal previousCost,
            decimal cumulativeQuantity, decimal averagePrice)
        {
            var deltaQuantity = cumulativeQuantity - previousQuantity;
            if (previousQuantity > 0m && previousCost == 0m)
                return averagePrice * deltaQuantity;

            var deltaCost = averagePrice * cumulativeQuantity - previousCost;
            return deltaCost != 0m ? deltaCost : averagePrice * deltaQuantity;
        }
    }
}
