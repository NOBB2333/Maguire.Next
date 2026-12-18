using Crawler.Abstractions.Cluster;

namespace Crawler.Cluster.Scaling;

/// <summary>
/// Pure deterministic per-pool elastic scaling calculator implementing the exact TECHNICAL-SPEC.md §12.4 formula:
/// <c>needed = ceil((ready_cost / target_clear_seconds + arrival_cost_per_sec) / sustainable_cost_per_worker_sec)</c>,
/// capped by <c>min(SourceQuotaCeiling, DbCommitCeiling, ObjectStoreCeiling, GlobalMaxWorkers)</c> with explicit
/// bottleneck attribution, hysteresis deadbands, cooldown window, and maximum scale step.
/// </summary>
public sealed class ElasticScalingCalculator
{
    /// <summary>Evaluates <paramref name="input"/> and returns a deterministic <see cref="ElasticScaleDecision"/>.</summary>
    public ElasticScaleDecision Evaluate(ElasticScaleInput input)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentException.ThrowIfNullOrWhiteSpace(input.PoolId);
        ArgumentOutOfRangeException.ThrowIfNegative(input.CurrentWorkers);
        ArgumentOutOfRangeException.ThrowIfNegative(input.MinWorkers);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(input.MaxScaleStep);
        ArgumentOutOfRangeException.ThrowIfNegative(input.SourceQuotaCeiling);
        ArgumentOutOfRangeException.ThrowIfNegative(input.DbCommitCeiling);
        ArgumentOutOfRangeException.ThrowIfNegative(input.ObjectStoreCeiling);
        ArgumentOutOfRangeException.ThrowIfNegative(input.GlobalMaxWorkers);

        if (double.IsNaN(input.ReadyCost) || double.IsInfinity(input.ReadyCost) || input.ReadyCost < 0.0)
        {
            throw new ArgumentOutOfRangeException(nameof(input), "ReadyCost must be finite and non-negative.");
        }

        if (double.IsNaN(input.ArrivalCostPerSec) || double.IsInfinity(input.ArrivalCostPerSec) || input.ArrivalCostPerSec < 0.0)
        {
            throw new ArgumentOutOfRangeException(nameof(input), "ArrivalCostPerSec must be finite and non-negative.");
        }

        if (double.IsNaN(input.TargetClearSeconds) || double.IsInfinity(input.TargetClearSeconds) || input.TargetClearSeconds <= 0.0)
        {
            throw new ArgumentOutOfRangeException(nameof(input), "TargetClearSeconds must be finite and positive.");
        }

        if (double.IsNaN(input.SustainableCostPerWorkerSec) || double.IsInfinity(input.SustainableCostPerWorkerSec) || input.SustainableCostPerWorkerSec <= 0.0)
        {
            throw new ArgumentOutOfRangeException(nameof(input), "SustainableCostPerWorkerSec must be finite and positive.");
        }

        if (double.IsNaN(input.ScaleUpHysteresisRatio) || double.IsInfinity(input.ScaleUpHysteresisRatio) || input.ScaleUpHysteresisRatio < 0.0)
        {
            throw new ArgumentOutOfRangeException(nameof(input), "ScaleUpHysteresisRatio must be finite and non-negative.");
        }

        if (double.IsNaN(input.ScaleDownHysteresisRatio) || double.IsInfinity(input.ScaleDownHysteresisRatio) || input.ScaleDownHysteresisRatio < 0.0)
        {
            throw new ArgumentOutOfRangeException(nameof(input), "ScaleDownHysteresisRatio must be finite and non-negative.");
        }

        // Exact §12.4 formula: ceil((ready_cost / target_clear_seconds + arrival_cost_per_sec) / sustainable_cost_per_worker_sec).
        // Overflow/Infinity safe clamp to int.MaxValue (WP08-10).
        var requiredCostPerSec = (input.ReadyCost / input.TargetClearSeconds) + input.ArrivalCostPerSec;
        int unconstrainedNeeded;
        if (requiredCostPerSec <= 0.0)
        {
            unconstrainedNeeded = 0;
        }
        else
        {
            var rawNeeded = Math.Ceiling(requiredCostPerSec / input.SustainableCostPerWorkerSec);
            unconstrainedNeeded = double.IsInfinity(requiredCostPerSec) || double.IsInfinity(rawNeeded) || rawNeeded >= int.MaxValue
                ? int.MaxValue
                : (int)rawNeeded;
        }

        // Compute downstream ceiling and attribute exact limiting bottleneck.
        var (effectiveCeiling, ceilingName) = ResolveTightestCeiling(input);
        var effectiveMin = Math.Min(input.MinWorkers, effectiveCeiling);

        string limitingBottleneck;
        int targetDesired;
        if (unconstrainedNeeded > effectiveCeiling)
        {
            targetDesired = effectiveCeiling;
            limitingBottleneck = ceilingName;
        }
        else if (unconstrainedNeeded < effectiveMin)
        {
            targetDesired = effectiveMin;
            limitingBottleneck = "min_workers";
        }
        else
        {
            targetDesired = unconstrainedNeeded;
            limitingBottleneck = "worker_capacity";
        }

        // Cooldown window guard prevents rapid thrashing.
        if (input.LastScaleActionAtUtc.HasValue &&
            input.CooldownWindow > TimeSpan.Zero &&
            (input.NowUtc - input.LastScaleActionAtUtc.Value) < input.CooldownWindow)
        {
            return new ElasticScaleDecision(
                DesiredWorkers: input.CurrentWorkers,
                UnconstrainedNeeded: unconstrainedNeeded,
                LimitingBottleneck: limitingBottleneck,
                Action: ElasticScaleAction.Hold,
                Reason: "cooldown_active");
        }

        if (targetDesired == input.CurrentWorkers)
        {
            var reason = unconstrainedNeeded > effectiveCeiling
                ? $"capped_by_{ceilingName}"
                : "at_target_capacity";
            return new ElasticScaleDecision(
                DesiredWorkers: input.CurrentWorkers,
                UnconstrainedNeeded: unconstrainedNeeded,
                LimitingBottleneck: limitingBottleneck,
                Action: ElasticScaleAction.Hold,
                Reason: reason);
        }

        if (targetDesired > input.CurrentWorkers)
        {
            var delta = targetDesired - input.CurrentWorkers;
            var deltaRatio = input.CurrentWorkers == 0
                ? double.PositiveInfinity
                : (double)delta / input.CurrentWorkers;

            if (deltaRatio < input.ScaleUpHysteresisRatio)
            {
                return new ElasticScaleDecision(
                    DesiredWorkers: input.CurrentWorkers,
                    UnconstrainedNeeded: unconstrainedNeeded,
                    LimitingBottleneck: limitingBottleneck,
                    Action: ElasticScaleAction.Hold,
                    Reason: "within_scale_up_hysteresis");
            }

            var stepped = (int)Math.Min(targetDesired, (long)input.CurrentWorkers + input.MaxScaleStep);
            var reason = stepped < targetDesired
                ? "scale_up_step_clamped"
                : unconstrainedNeeded > effectiveCeiling
                    ? $"scale_up_capped_by_{ceilingName}"
                    : "scale_up_backlog_demand";

            return new ElasticScaleDecision(
                DesiredWorkers: stepped,
                UnconstrainedNeeded: unconstrainedNeeded,
                LimitingBottleneck: limitingBottleneck,
                Action: ElasticScaleAction.ScaleUp,
                Reason: reason);
        }
        else
        {
            var delta = input.CurrentWorkers - targetDesired;
            var deltaRatio = input.CurrentWorkers == 0
                ? 0.0
                : (double)delta / input.CurrentWorkers;

            if (deltaRatio < input.ScaleDownHysteresisRatio)
            {
                return new ElasticScaleDecision(
                    DesiredWorkers: input.CurrentWorkers,
                    UnconstrainedNeeded: unconstrainedNeeded,
                    LimitingBottleneck: limitingBottleneck,
                    Action: ElasticScaleAction.Hold,
                    Reason: "within_scale_down_hysteresis");
            }

            var stepped = Math.Max(targetDesired, input.CurrentWorkers - input.MaxScaleStep);
            var reason = stepped > targetDesired
                ? "scale_down_step_clamped"
                : "scale_down_excess_capacity";

            return new ElasticScaleDecision(
                DesiredWorkers: stepped,
                UnconstrainedNeeded: unconstrainedNeeded,
                LimitingBottleneck: limitingBottleneck,
                Action: ElasticScaleAction.ScaleDown,
                Reason: reason);
        }
    }

    private static (int Value, string Name) ResolveTightestCeiling(ElasticScaleInput input)
    {
        var bestValue = input.SourceQuotaCeiling;
        var bestName = "source_quota";

        if (input.DbCommitCeiling < bestValue)
        {
            bestValue = input.DbCommitCeiling;
            bestName = "db_commit";
        }

        if (input.ObjectStoreCeiling < bestValue)
        {
            bestValue = input.ObjectStoreCeiling;
            bestName = "object_store";
        }

        if (input.GlobalMaxWorkers < bestValue)
        {
            bestValue = input.GlobalMaxWorkers;
            bestName = "global_max_workers";
        }

        return (bestValue, bestName);
    }
}
