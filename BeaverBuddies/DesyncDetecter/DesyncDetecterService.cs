using BeaverBuddies.Events;
using BeaverBuddies.IO;
using BeaverBuddies.Reporting;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using TimberNet;
using Timberborn.Common;

namespace BeaverBuddies.DesyncDetecter
{
    [Serializable]
    public struct Trace
    {
        public string message;
        public string stackTrace;
    }

    [Serializable]
    public class TraceLoggedForTickEvent : ReplayEvent
    {
        // tick refers to the tick for which these traces are captured,
        // while ReplayEvent.ticksSinceLoad is when the event was sent.
        public int tick;
        public List<Trace> traces;

        // Newer peers use the count and digest to verify entries omitted from
        // the bounded diagnostic prefix. -1 preserves old replay compatibility.
        public int totalTraceCount = -1;
        public string traceDigest;

        public override void Replay(IReplayContext context)
        {
            // VerifyTraces returns false only once a divergence has survived the
            // neighbouring-tick tolerance and the confirmation window, so a
            // false result is a real desync - including ones the random-state
            // check cannot see, such as the yielder candidate-order divergences.
            // Enter recovery instead of continuing on divergent state.
            if (!DesyncDetecterService.VerifyTraces(
                    tick, traces, totalTraceCount, traceDigest))
            {
                var replayService = context.GetSingleton<ReplayService>();
                replayService.HandleDesync();
            }
        }
    }

    public class DesyncDetecterService : RegisteredSingleton, IResettableSingleton
    {
        private readonly struct TraceCallSite : IEquatable<TraceCallSite>
        {
            public TraceCallSite(string member, string file, int line)
            {
                Member = member ?? "";
                File = file ?? "";
                Line = line;
            }

            public string Member { get; }
            public string File { get; }
            public int Line { get; }

            public bool Equals(TraceCallSite other) =>
                Line == other.Line &&
                string.Equals(Member, other.Member, StringComparison.Ordinal) &&
                string.Equals(File, other.File, StringComparison.Ordinal);

            public override bool Equals(object obj) =>
                obj is TraceCallSite other && Equals(other);

            public override int GetHashCode()
            {
                unchecked
                {
                    int hash = 17;
                    hash = hash * 31 + Line;
                    hash = hash * 31 + StringComparer.Ordinal.GetHashCode(Member);
                    hash = hash * 31 + StringComparer.Ordinal.GetHashCode(File);
                    return hash;
                }
            }

            public string ToDisplayString() =>
                $"{Path.GetFileName(File)}:{Line} ({Member})";
        }

        private const int MaxTraceTicks = 10;
        private const int MaxSharedReportEntries = 50;
        private const int MaxRetainedDesyncTraceLength = 256 * 1024;

        // Traces are bucketed by whichever tick is current when the traced code
        // runs, so a peer can file identical gameplay under a neighbouring tick.
        // A mismatch is therefore only believed once it fails to match those
        // neighbouring batches (within this tick window) and then persists for
        // ConfirmedDesyncThreshold consecutive ticks without a clean or rescued
        // verification in between.
        private const int NeighbourTickWindow = 2;
        private const int ConfirmedDesyncThreshold = 3;

        // Only the client verifies traces, and a full report walks the
        // retained history, rebuilds a large string and writes it through
        // Unity's synchronous logger - far too expensive to repeat at tick
        // rate. Report the first of a run in full, then summarise. A confirmed
        // divergence enters recovery, so reporting still has to work for
        // single mismatches that never reach the confirmation threshold.
        private const int FullReportInterval = 200;
        private const int CleanTicksToResetReporting = 100;

        private static readonly object traceLock = new object();
        private static readonly List<BoundedTraceBuffer> traces =
            new List<BoundedTraceBuffer>();
        private static readonly ConcurrentDictionary<TraceCallSite, string> callSites =
            new ConcurrentDictionary<TraceCallSite, string>();

        private static int currentTick;
        private static string lastDesyncTrace;
        private static int divergentTickCount;
        private static int cleanTickStreak;
        private static int unconfirmedDivergenceStreak;

        DesyncDetecterService()
        {
            Reset();
        }

        public void Reset()
        {
            lock (traceLock)
            {
                currentTick = -1;
                lastDesyncTrace = null;
                divergentTickCount = 0;
                cleanTickStreak = 0;
                unconfirmedDivergenceStreak = 0;
                traces.Clear();
                traces.Add(new BoundedTraceBuffer());
            }
            if (Settings.Debug)
                Trace("Start Preload");
        }

        public static IEnumerable<ReplayEvent> CreateReplayEventsAndClear()
        {
            var replayEvents = new List<ReplayEvent>();
            lock (traceLock)
            {
                int tick = currentTick - (traces.Count - 1);
                foreach (BoundedTraceBuffer batch in traces)
                {
                    IReadOnlyList<BoundedTraceEntry> details = batch.Entries;
                    string first = details.Count == 0 ? null : details[0].Message;
                    Plugin.Log($"Sending {tick}: {batch.TotalCount} trace(s) " +
                        $"({batch.OmittedCount} summarized); first = {first}");
                    replayEvents.Add(new TraceLoggedForTickEvent
                    {
                        tick = tick++,
                        totalTraceCount = batch.TotalCount,
                        traceDigest = batch.Digest.ToString(
                            "X16", CultureInfo.InvariantCulture),
                        // Call-site labels stay local. The receiving peer needs
                        // only deterministic messages plus the full digest.
                        traces = details.Select(detail => new Trace
                        {
                            message = detail.Message,
                            stackTrace = null,
                        }).ToList(),
                    });
                }
                traces.Clear();
            }
            return replayEvents;
        }

        public static void StartTick(int tick)
        {
            if (!Settings.Debug)
                return;

            lock (traceLock)
            {
                if (tick < currentTick)
                {
                    Plugin.LogError($"Ticks cannot decrease! {tick} < {currentTick}");
                    currentTick = tick - 1;
                    traces.Clear();
                }
                while (currentTick < tick)
                {
                    currentTick++;
                    traces.Add(new BoundedTraceBuffer());
                    Trace($"Tick {tick} started");
                }
            }
        }

        public static void Trace(
            string message,
            bool warnIfNotDebug = true,
            [CallerMemberName] string member = "",
            [CallerFilePath] string file = "",
            [CallerLineNumber] int line = 0)
        {
            if (!Settings.Debug)
            {
                if (warnIfNotDebug)
                    Plugin.LogWarning(
                        "DesyncDetectorService.Trace called not in debug mode");
                return;
            }

            var key = new TraceCallSite(member, file, line);
            if (!callSites.TryGetValue(key, out string callSite))
                callSite = callSites.GetOrAdd(key, key.ToDisplayString());

            lock (traceLock)
            {
                if (traces.Count == 0)
                    return;
                traces[traces.Count - 1].Add(message, callSite);
            }
        }

        public static string GetLastDesyncTrace()
        {
            lock (traceLock)
                return lastDesyncTrace;
        }

        public static string GetLastDesyncID()
        {
            return ReportingService.GetStringHash(GetLastDesyncTrace());
        }

        public static bool VerifyTraces(
            int tick,
            List<Trace> otherTraces,
            int otherTotalCount = -1,
            string otherDigest = null)
        {
            if (!Settings.Debug)
            {
                Plugin.LogWarning(
                    "DesyncDetectorService.VerifyTraces called not in debug mode");
                return true;
            }

            lock (traceLock)
            {
                if (tick > currentTick)
                {
                    Plugin.LogError($"Verifying future tick! {tick} > {currentTick}");
                    return false;
                }

                int index = traces.Count - 1 + tick - currentTick;
                if (index < 0)
                {
                    Plugin.LogWarning(
                        $"Attempting to verify already deleted tick {tick}");
                    return true;
                }
                if (index >= traces.Count)
                {
                    Plugin.LogError(
                        $"Trace history for tick {tick} is not available");
                    return false;
                }

                BoundedTraceBuffer myBatch = traces[index];
                // Compare against the stored entries directly. Copying them into
                // a List<Trace> allocated one object per trace on every tick, and
                // only the client verifies - about 1000 traces each second, or
                // 5 million over an evening. The copy is only needed to report.
                IReadOnlyList<BoundedTraceEntry> myEntries = myBatch.Entries;
                otherTraces = otherTraces ?? new List<Trace>();

                ulong parsedDigest = 0;
                bool hasSummary = otherTotalCount >= 0 &&
                    ulong.TryParse(otherDigest, NumberStyles.HexNumber,
                        CultureInfo.InvariantCulture, out parsedDigest);
                bool summaryMatches = !hasSummary ||
                    (otherTotalCount == myBatch.TotalCount &&
                        parsedDigest == myBatch.Digest);

                int sharedCount = Math.Min(myEntries.Count, otherTraces.Count);
                int errorIndex = -1;
                for (int i = 0; i < sharedCount; i++)
                {
                    if (!string.Equals(myEntries[i].Message, otherTraces[i].message,
                        StringComparison.Ordinal))
                    {
                        errorIndex = i;
                        break;
                    }
                }
                if (errorIndex == -1 &&
                    (myEntries.Count != otherTraces.Count || !summaryMatches))
                {
                    errorIndex = sharedCount;
                }

                if (errorIndex == -1)
                {
                    if (divergentTickCount > 0 &&
                        ++cleanTickStreak >= CleanTicksToResetReporting)
                    {
                        divergentTickCount = 0;
                        cleanTickStreak = 0;
                    }
                    unconfirmedDivergenceStreak = 0;
                    PruneHistoryLocked(index);
                    return true;
                }

                // A neighbouring-tick match explains the mismatch as trace
                // bucketing rather than divergent simulation, so it must not
                // count toward - let alone trigger - desync recovery.
                if (MatchesNeighbouringTickBatch(
                        index, otherTraces, out int neighbourTick))
                {
                    unconfirmedDivergenceStreak = 0;
                    Plugin.Log(
                        $"Trace batch for tick {tick} matches local tick " +
                        $"{neighbourTick}; treating it as tick-bucketing, " +
                        "not a desync.");
                    PruneHistoryLocked(index);
                    return true;
                }

                cleanTickStreak = 0;
                bool reportInFull = divergentTickCount % FullReportInterval == 0;
                divergentTickCount++;

                if (reportInFull)
                {
                    // Build before pruning; the report reads the retained history.
                    string report = BuildDesyncReport(
                        tick, index, errorIndex, myBatch, myEntries, otherTraces,
                        hasSummary, otherTotalCount, otherDigest).ToString();
                    AppendDesyncTraceLocked(report);
                    Plugin.LogWarning(report);
                }
                else
                {
                    Plugin.LogWarning(
                        $"Trace divergence at tick {tick} (local {myBatch.TotalCount}, " +
                        $"remote {otherTotalCount}); {divergentTickCount} without a " +
                        "clean run, full report throttled.");
                }

                PruneHistoryLocked(index);
                // Only a divergence that keeps failing the comparison tick
                // after tick is a real desync; a bucketing artifact that the
                // neighbouring-tick check cannot fully explain is transient
                // and must not tear the session down on its own.
                unconfirmedDivergenceStreak++;
                if (unconfirmedDivergenceStreak < ConfirmedDesyncThreshold)
                {
                    Plugin.LogWarning(
                        $"Trace divergence at tick {tick} is not yet confirmed " +
                        $"({unconfirmedDivergenceStreak}/{ConfirmedDesyncThreshold} " +
                        "consecutive ticks); recovery is deferred.");
                    return true;
                }
                return false;
            }
        }

        /// <summary>
        /// Checks whether the incoming batch matches one of the neighbouring
        /// local batches once each side's leading "Tick N started" marker is
        /// ignored. A match means both peers traced identical gameplay but
        /// bucketed it under different ticks, which is not a divergence.
        /// Callers hold <see cref="traceLock"/>.
        /// </summary>
        private static bool MatchesNeighbouringTickBatch(
            int index, List<Trace> otherTraces, out int neighbourTick)
        {
            for (int offset = -NeighbourTickWindow;
                offset <= NeighbourTickWindow; offset++)
            {
                if (offset == 0)
                    continue;
                int neighbour = index + offset;
                if (neighbour < 0 || neighbour >= traces.Count)
                    continue;
                IReadOnlyList<BoundedTraceEntry> neighbourEntries =
                    traces[neighbour].Entries;
                if (MessagesMatchIgnoringTickMarkers(neighbourEntries, otherTraces))
                {
                    neighbourTick = currentTick - (traces.Count - 1) + neighbour;
                    return true;
                }
            }
            neighbourTick = -1;
            return false;
        }

        private static bool MessagesMatchIgnoringTickMarkers(
            IReadOnlyList<BoundedTraceEntry> localEntries, List<Trace> otherTraces)
        {
            int localStart = localEntries.Count > 0 &&
                IsTickStartMarker(localEntries[0].Message) ? 1 : 0;
            int otherStart = otherTraces.Count > 0 &&
                IsTickStartMarker(otherTraces[0].message) ? 1 : 0;
            int localCount = localEntries.Count - localStart;
            int otherCount = otherTraces.Count - otherStart;
            if (localCount != otherCount)
                return false;
            for (int i = 0; i < localCount; i++)
            {
                if (!string.Equals(localEntries[localStart + i].Message,
                        otherTraces[otherStart + i].message,
                        StringComparison.Ordinal))
                {
                    return false;
                }
            }
            return true;
        }

        private static bool IsTickStartMarker(string message) =>
            message != null &&
            message.StartsWith("Tick ", StringComparison.Ordinal) &&
            message.EndsWith(" started", StringComparison.Ordinal);

        /// <summary>
        /// Drops history the peers can no longer be comparing. Runs whether or
        /// not the batches matched: divergence no longer stops the session, so
        /// a peer that keeps diverging must not grow this list without bound.
        /// </summary>
        private static void PruneHistoryLocked(int index)
        {
            int toDelete = index - MaxTraceTicks;
            while (toDelete-- > 0)
                traces.RemoveAt(0);
        }

        /// <summary>
        /// Retains the most recent reports for bug reporting. Callers hold
        /// <see cref="traceLock"/>. The buffer is capped because trace
        /// divergence is no longer fatal, so reports can arrive indefinitely.
        /// </summary>
        private static void AppendDesyncTraceLocked(string report)
        {
            lastDesyncTrace = (lastDesyncTrace ?? "") + report;
            if (lastDesyncTrace.Length > MaxRetainedDesyncTraceLength)
            {
                lastDesyncTrace = lastDesyncTrace.Substring(
                    lastDesyncTrace.Length - MaxRetainedDesyncTraceLength);
            }
        }

        private static StringBuilder BuildDesyncReport(
            int tick,
            int historyIndex,
            int errorIndex,
            BoundedTraceBuffer myBatch,
            IReadOnlyList<BoundedTraceEntry> myEntries,
            List<Trace> otherTraces,
            bool hasSummary,
            int otherTotalCount,
            string otherDigest)
        {
            var sb = new StringBuilder();
            sb.AppendLine($"Desync detected for tick {tick}!");
            if (hasSummary)
            {
                sb.AppendLine($"Local trace summary: {myBatch.TotalCount} item(s), " +
                    $"digest {myBatch.Digest:X16}");
                sb.AppendLine($"Remote trace summary: {otherTotalCount} item(s), " +
                    $"digest {otherDigest}");
            }

            sb.AppendLine("========== Trace history ==========");
            for (int i = 0; i < historyIndex; i++)
                LogTraces(sb, i);

            sb.AppendLine(
                $"========== Shared History for Desynced Tick {tick} ==========");
            int sharedStart = Math.Max(0, errorIndex - MaxSharedReportEntries);
            if (sharedStart > 0)
                sb.AppendLine($"... ({sharedStart} shared trace entries omitted)");
            for (int i = sharedStart; i < errorIndex && i < myEntries.Count; i++)
                LogTrace(sb, myEntries[i], i > errorIndex - 5);

            sb.AppendLine("========== Desynced Trace ==========");
            sb.AppendLine("---------- My Trace ----------");
            PrintEntriesAt(sb, myEntries, errorIndex);
            sb.AppendLine("---------- Other Trace ----------");
            PrintTracesAt(sb, otherTraces, errorIndex);
            sb.AppendLine("========== Desynced Log End ==========");
            return sb;
        }

        private static void PrintEntriesAt(
            StringBuilder sb,
            IReadOnlyList<BoundedTraceEntry> entries,
            int startIndex,
            int maxToPrint = 10)
        {
            if (startIndex >= entries.Count)
            {
                sb.AppendLine("No detailed trace (index was summarized or out of bounds)");
                return;
            }
            int count = 0;
            for (int i = startIndex; i < entries.Count; i++)
            {
                LogTrace(sb, entries[i], true);
                if (++count >= maxToPrint)
                {
                    sb.AppendLine("... (more traces)");
                    break;
                }
            }
        }

        private static void PrintTracesAt(
            StringBuilder sb,
            List<Trace> traceList,
            int startIndex,
            int maxToPrint = 10)
        {
            if (startIndex >= traceList.Count)
            {
                sb.AppendLine("No detailed trace (index was summarized or out of bounds)");
                return;
            }
            int count = 0;
            for (int i = startIndex; i < traceList.Count; i++)
            {
                LogTrace(sb, traceList[i], true);
                if (++count >= maxToPrint)
                {
                    sb.AppendLine("... (more traces)");
                    break;
                }
            }
        }

        private static void LogTraces(
            StringBuilder sb,
            int index,
            int maxToPrint = 5)
        {
            BoundedTraceBuffer batch = traces[index];
            IReadOnlyList<BoundedTraceEntry> tickTraces = batch.Entries;
            int startIndex = 0;
            if (tickTraces.Count > maxToPrint)
            {
                startIndex = tickTraces.Count - maxToPrint;
                LogTrace(sb, "(more traces...)", null);
            }
            for (int i = startIndex; i < tickTraces.Count; i++)
                LogTrace(sb, tickTraces[i].Message, null);
            if (batch.OmittedCount > 0)
            {
                sb.AppendLine($"... ({batch.OmittedCount} trace entries summarized; " +
                    $"digest {batch.Digest:X16})");
            }
            sb.AppendLine("----------------------------------");
        }

        private static void LogTrace(
            StringBuilder sb,
            Trace trace,
            bool withStack = false)
        {
            LogTrace(sb, trace.message, withStack ? trace.stackTrace : null);
        }

        private static void LogTrace(
            StringBuilder sb,
            BoundedTraceEntry entry,
            bool withStack = false)
        {
            LogTrace(sb, entry.Message, withStack ? entry.CallSite : null);
        }

        private static void LogTrace(
            StringBuilder sb,
            string message,
            string stack)
        {
            sb.AppendLine(message);
            if (stack != null)
            {
                sb.AppendLine(stack);
                sb.AppendLine("--------------");
            }
        }
    }
}
