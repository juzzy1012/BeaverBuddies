using System.Collections.Generic;
using System.Globalization;
using System.Text;
using HarmonyLib;
using Timberborn.EntitySystem;
using Timberborn.YielderFinding;

namespace BeaverBuddies.DesyncDetecter
{
    /// <summary>
    /// Records the candidate list behind a beaver's choice of yielder
    /// (a tree, a bush, or another harvestable resource).
    ///
    /// Desync reports show that the first line that differs is almost always a
    /// walk target: the two machines send the same beaver to two different
    /// resources that are about the same distance away. The winner is chosen in
    /// ClosestYielderFinder.AddCloserYielder, which replaces the current best
    /// only when the new distance is strictly smaller. On a tie the candidate
    /// that arrives first therefore wins, and the arrival order comes from
    /// InRangeYielders._yieldersInRange. That list is appended to as entities
    /// initialize, so its order depends on the history of the session.
    ///
    /// This trace makes the two possible causes tell each other apart:
    ///  * The order digest differs, but the set digest agrees: the two machines
    ///    see the same resources in a different order.
    ///  * Both digests agree, but the winner differs: the distances differ.
    /// The tie count says whether the choice was decided by order at all.
    /// </summary>
    static class YielderSelectionTrace
    {
        private const ulong FnvOffsetBasis = 14695981039346656037UL;
        private const ulong FnvPrime = 1099511628211UL;

        // Enough entries to identify the contested resources without filling
        // the trace buffer during a busy tick.
        private const int MaxListedCandidates = 16;

        private struct Candidate
        {
            public string EntityId;
            public string GoodId;
            public float Distance;
        }

        private static readonly List<Candidate> candidates = new List<Candidate>();
        private static bool searching;

        public static void BeginSearch()
        {
            candidates.Clear();
            searching = true;
        }

        public static void AddCandidate(ReachableYielder reachableYielder)
        {
            if (!searching) return;
            var yielder = reachableYielder.Yielder;
            // Manually check since MonoBehavior doesn't support null conditional operator
            if (!(bool)yielder) return;
            candidates.Add(new Candidate()
            {
                EntityId = yielder.GetComponent<EntityComponent>().EntityId.ToString(),
                GoodId = yielder.Yield.GoodId,
                Distance = reachableYielder.Distance,
            });
        }

        public static void EndSearch(Dictionary<string, ReachableYielder> winners)
        {
            if (!searching) return;
            searching = false;

            // A search that found nothing to contest tells us nothing.
            if (candidates.Count == 0) return;

            // Order-sensitive over arrival order, and order-insensitive over the
            // same entries. Comparing the pair separates an ordering difference
            // from a difference in the set of candidates.
            ulong orderDigest = FnvOffsetBasis;
            ulong setDigest = 0;
            for (int i = 0; i < candidates.Count; i++)
            {
                ulong entry = Fnv(FnvOffsetBasis, candidates[i].EntityId);
                orderDigest = Fnv(orderDigest, candidates[i].EntityId);
                setDigest ^= entry;
            }

            var message = new StringBuilder();
            message.Append("Yielder search: n=").Append(candidates.Count);
            message.Append(" order=").Append(orderDigest.ToString("X16"));
            message.Append(" set=").Append(setDigest.ToString("X16"));

            message.Append(" [");
            int listed = candidates.Count < MaxListedCandidates
                ? candidates.Count : MaxListedCandidates;
            for (int i = 0; i < listed; i++)
            {
                if (i > 0) message.Append(',');
                message.Append(ShortId(candidates[i].EntityId));
            }
            if (candidates.Count > listed)
                message.Append("+").Append(candidates.Count - listed);
            message.Append(']');

            // Sort the winners so that the trace itself never depends on the
            // iteration order of the dictionary we are inspecting.
            var goodIds = new List<string>(winners.Keys);
            goodIds.Sort(System.StringComparer.Ordinal);
            for (int i = 0; i < goodIds.Count; i++)
            {
                string goodId = goodIds[i];
                ReachableYielder winner = winners[goodId];
                // Manually check since MonoBehavior doesn't support null conditional operator
                if (!(bool)winner.Yielder) continue;

                message.Append(" -> ").Append(goodId).Append(':');
                message.Append(ShortId(
                    winner.Yielder.GetComponent<EntityComponent>().EntityId.ToString()));
                message.Append('@').Append(
                    winner.Distance.ToString("F4", CultureInfo.InvariantCulture));

                // How many candidates for this good sat at exactly the winning
                // distance. More than one means arrival order decided the pick.
                int ties = 0;
                for (int j = 0; j < candidates.Count; j++)
                {
                    if (candidates[j].GoodId == goodId
                        && candidates[j].Distance == winner.Distance)
                        ties++;
                }
                message.Append(" ties=").Append(ties);
            }

            DesyncDetecterService.Trace(message.ToString());
        }

        private static string ShortId(string entityId)
        {
            return entityId.Length > 8 ? entityId.Substring(0, 8) : entityId;
        }

        private static ulong Fnv(ulong value, string text)
        {
            if (text == null) return value;
            for (int i = 0; i < text.Length; i++)
            {
                value ^= (byte)text[i];
                value *= FnvPrime;
                value ^= (byte)(text[i] >> 8);
                value *= FnvPrime;
            }
            return value;
        }
    }

    [HarmonyPatch(typeof(ClosestYielderFinder), "FindClosestYielders")]
    class ClosestYielderFinderFindClosestYieldersPatcher
    {
        // Runs before the candidates arrive, so the accumulator starts empty
        // even if a previous search was cut short.
        static void Prefix()
        {
            if (!Settings.Debug) return;
            YielderSelectionTrace.BeginSearch();
        }

        static void Postfix(ClosestYielderFinder __instance)
        {
            if (!Settings.Debug) return;
            YielderSelectionTrace.EndSearch(__instance._yielders);
        }
    }

    [HarmonyPatch(typeof(ClosestYielderFinder), "AddCloserYielder")]
    class ClosestYielderFinderAddCloserYielderPatcher
    {
        // Called once per yielding candidate, in the order they arrive from
        // InRangeYielders. That order is the thing under investigation.
        static void Prefix(ReachableYielder reachableYielder)
        {
            if (!Settings.Debug) return;
            YielderSelectionTrace.AddCandidate(reachableYielder);
        }
    }
}
