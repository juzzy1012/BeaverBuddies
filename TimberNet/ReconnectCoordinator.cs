using System;
using System.Diagnostics;

namespace TimberNet
{
    /// <summary>
    /// Supplies timestamps from a monotonic clock. Timestamps use <see cref="Frequency"/>
    /// units per second and must never move backwards.
    /// </summary>
    public interface IMonotonicClock
    {
        long GetTimestamp();
        long Frequency { get; }
    }

    public sealed class StopwatchMonotonicClock : IMonotonicClock
    {
        public static readonly StopwatchMonotonicClock Instance =
            new StopwatchMonotonicClock();

        private StopwatchMonotonicClock() { }

        public long GetTimestamp() => Stopwatch.GetTimestamp();
        public long Frequency => Stopwatch.Frequency;
    }

    public sealed class ReconnectPolicy
    {
        public ReconnectPolicy(TimeSpan absoluteTimeout, TimeSpan initialRetryDelay,
            TimeSpan maximumRetryDelay)
        {
            if (absoluteTimeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(absoluteTimeout));
            if (initialRetryDelay < TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(initialRetryDelay));
            if (maximumRetryDelay < initialRetryDelay)
                throw new ArgumentOutOfRangeException(nameof(maximumRetryDelay));

            AbsoluteTimeout = absoluteTimeout;
            InitialRetryDelay = initialRetryDelay;
            MaximumRetryDelay = maximumRetryDelay;
        }

        public TimeSpan AbsoluteTimeout { get; }
        public TimeSpan InitialRetryDelay { get; }
        public TimeSpan MaximumRetryDelay { get; }
    }

    public enum ReconnectPhase
    {
        Idle,
        WaitingToRetry,
        Connecting,
        AwaitingCompletion,
        Completed,
        TimedOut,
        Cancelled,
    }

    public readonly struct ReconnectAttempt : IEquatable<ReconnectAttempt>
    {
        internal ReconnectAttempt(long sessionGeneration, long connectionGeneration)
        {
            SessionGeneration = sessionGeneration;
            ConnectionGeneration = connectionGeneration;
        }

        public long SessionGeneration { get; }
        public long ConnectionGeneration { get; }

        public bool Equals(ReconnectAttempt other) =>
            SessionGeneration == other.SessionGeneration &&
            ConnectionGeneration == other.ConnectionGeneration;

        public override bool Equals(object? obj) =>
            obj is ReconnectAttempt other && Equals(other);

        public override int GetHashCode() =>
            unchecked((SessionGeneration.GetHashCode() * 397) ^
                ConnectionGeneration.GetHashCode());

        public static bool operator ==(ReconnectAttempt left, ReconnectAttempt right) =>
            left.Equals(right);

        public static bool operator !=(ReconnectAttempt left, ReconnectAttempt right) =>
            !left.Equals(right);
    }

    public readonly struct ReconnectSnapshot
    {
        internal ReconnectSnapshot(ReconnectPhase phase, long sessionGeneration,
            long connectionGeneration, int failedAttempts, long absoluteDeadline,
            long attemptDeadline, long nextAttemptTimestamp)
        {
            Phase = phase;
            SessionGeneration = sessionGeneration;
            ConnectionGeneration = connectionGeneration;
            FailedAttempts = failedAttempts;
            AbsoluteDeadline = absoluteDeadline;
            AttemptDeadline = attemptDeadline;
            NextAttemptTimestamp = nextAttemptTimestamp;
        }

        public ReconnectPhase Phase { get; }
        public long SessionGeneration { get; }
        public long ConnectionGeneration { get; }
        public int FailedAttempts { get; }
        public long AbsoluteDeadline { get; }
        public long AttemptDeadline { get; }
        public long NextAttemptTimestamp { get; }
        public bool IsActive => Phase == ReconnectPhase.WaitingToRetry ||
            Phase == ReconnectPhase.Connecting ||
            Phase == ReconnectPhase.AwaitingCompletion;
    }

    /// <summary>
    /// Thread-safe, transport-independent reconnect state machine. A session has
    /// one immutable absolute deadline. Attempt-specific budgets may shorten that
    /// deadline, but can never extend it. All attempt callbacks are generation
    /// checked, and successful completion is accepted exactly once.
    /// </summary>
    public sealed class ReconnectCoordinator
    {
        private readonly object stateLock = new object();
        private readonly IMonotonicClock clock;
        private readonly ReconnectPolicy policy;

        private ReconnectPhase phase = ReconnectPhase.Idle;
        private long sessionGeneration;
        private long connectionGeneration;
        private long currentConnectionGeneration;
        private long absoluteDeadline;
        private long attemptDeadline;
        private long nextAttemptTimestamp;
        private long lastTimestamp = long.MinValue;
        private int failedAttempts;

        public ReconnectCoordinator(IMonotonicClock clock, ReconnectPolicy policy)
        {
            this.clock = clock ?? throw new ArgumentNullException(nameof(clock));
            this.policy = policy ?? throw new ArgumentNullException(nameof(policy));
            if (clock.Frequency <= 0)
                throw new ArgumentOutOfRangeException(nameof(clock),
                    "The monotonic clock frequency must be positive.");
        }

        public long BeginSession(bool immediate = false)
        {
            lock (stateLock)
            {
                long now = NowLocked();
                sessionGeneration = IncrementGeneration(sessionGeneration);
                currentConnectionGeneration = 0;
                failedAttempts = 0;
                absoluteDeadline = AddDurationSaturated(now, policy.AbsoluteTimeout);
                attemptDeadline = absoluteDeadline;
                nextAttemptTimestamp = immediate
                    ? now
                    : Min(absoluteDeadline,
                        AddDurationSaturated(now, policy.InitialRetryDelay));
                phase = ReconnectPhase.WaitingToRetry;
                return sessionGeneration;
            }
        }

        public ReconnectSnapshot GetSnapshot()
        {
            lock (stateLock)
            {
                RefreshTimeoutsLocked(NowLocked());
                return SnapshotLocked();
            }
        }

        public bool TryBeginAttempt(out ReconnectAttempt attempt)
        {
            lock (stateLock)
            {
                long now = NowLocked();
                RefreshTimeoutsLocked(now);
                if (phase != ReconnectPhase.WaitingToRetry || now < nextAttemptTimestamp)
                {
                    attempt = default;
                    return false;
                }

                connectionGeneration = IncrementGeneration(connectionGeneration);
                currentConnectionGeneration = connectionGeneration;
                attemptDeadline = absoluteDeadline;
                phase = ReconnectPhase.Connecting;
                attempt = CurrentAttemptLocked();
                return true;
            }
        }

        public bool MarkConnected(ReconnectAttempt attempt)
        {
            lock (stateLock)
            {
                RefreshTimeoutsLocked(NowLocked());
                if (phase != ReconnectPhase.Connecting || !IsCurrentLocked(attempt))
                    return false;
                phase = ReconnectPhase.AwaitingCompletion;
                return true;
            }
        }

        /// <summary>
        /// Applies a per-attempt timeout. The resulting attempt deadline is always
        /// clamped to the session's immutable absolute deadline.
        /// </summary>
        public bool LimitCurrentAttempt(ReconnectAttempt attempt, TimeSpan budget)
        {
            if (budget <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(budget));

            lock (stateLock)
            {
                long now = NowLocked();
                RefreshTimeoutsLocked(now);
                if ((phase != ReconnectPhase.Connecting &&
                    phase != ReconnectPhase.AwaitingCompletion) ||
                    !IsCurrentLocked(attempt))
                {
                    return false;
                }

                attemptDeadline = Min(absoluteDeadline,
                    AddDurationSaturated(now, budget));
                return true;
            }
        }

        public bool FailAttempt(ReconnectAttempt attempt)
        {
            lock (stateLock)
            {
                long now = NowLocked();
                RefreshTimeoutsLocked(now);
                if ((phase != ReconnectPhase.Connecting &&
                    phase != ReconnectPhase.AwaitingCompletion) ||
                    !IsCurrentLocked(attempt))
                {
                    return false;
                }

                ScheduleRetryLocked(now);
                return true;
            }
        }

        public bool TryComplete(ReconnectAttempt attempt)
        {
            lock (stateLock)
            {
                RefreshTimeoutsLocked(NowLocked());
                if ((phase != ReconnectPhase.Connecting &&
                    phase != ReconnectPhase.AwaitingCompletion) ||
                    !IsCurrentLocked(attempt))
                {
                    return false;
                }

                phase = ReconnectPhase.Completed;
                return true;
            }
        }

        public bool Cancel()
        {
            lock (stateLock)
            {
                NowLocked();
                if (phase == ReconnectPhase.Cancelled ||
                    phase == ReconnectPhase.Completed ||
                    phase == ReconnectPhase.TimedOut)
                    return false;
                phase = ReconnectPhase.Cancelled;
                currentConnectionGeneration = 0;
                return true;
            }
        }

        private void RefreshTimeoutsLocked(long now)
        {
            if (!IsActivePhase(phase))
                return;

            if (now >= absoluteDeadline)
            {
                phase = ReconnectPhase.TimedOut;
                currentConnectionGeneration = 0;
                return;
            }

            if ((phase == ReconnectPhase.Connecting ||
                phase == ReconnectPhase.AwaitingCompletion) &&
                now >= attemptDeadline)
            {
                ScheduleRetryLocked(now);
            }
        }

        private void ScheduleRetryLocked(long now)
        {
            failedAttempts = failedAttempts == int.MaxValue
                ? int.MaxValue
                : failedAttempts + 1;
            currentConnectionGeneration = 0;
            TimeSpan delay = RetryDelay(failedAttempts);
            nextAttemptTimestamp = Min(absoluteDeadline,
                AddDurationSaturated(now, delay));
            phase = ReconnectPhase.WaitingToRetry;
        }

        private TimeSpan RetryDelay(int failureCount)
        {
            if (policy.InitialRetryDelay == TimeSpan.Zero)
                return TimeSpan.Zero;

            long ticks = policy.InitialRetryDelay.Ticks;
            int doublings = Math.Min(Math.Max(0, failureCount - 1), 62);
            for (int index = 0; index < doublings &&
                ticks < policy.MaximumRetryDelay.Ticks; index++)
            {
                ticks = ticks > long.MaxValue / 2 ? long.MaxValue : ticks * 2;
            }
            return TimeSpan.FromTicks(Math.Min(ticks,
                policy.MaximumRetryDelay.Ticks));
        }

        private bool IsCurrentLocked(ReconnectAttempt attempt) =>
            attempt.SessionGeneration == sessionGeneration &&
            attempt.ConnectionGeneration != 0 &&
            attempt.ConnectionGeneration == currentConnectionGeneration;

        private ReconnectAttempt CurrentAttemptLocked() =>
            new ReconnectAttempt(sessionGeneration, currentConnectionGeneration);

        private ReconnectSnapshot SnapshotLocked() => new ReconnectSnapshot(
            phase, sessionGeneration, currentConnectionGeneration, failedAttempts,
            absoluteDeadline, attemptDeadline, nextAttemptTimestamp);

        private long NowLocked()
        {
            long now = clock.GetTimestamp();
            if (now < lastTimestamp)
                throw new InvalidOperationException("The monotonic clock moved backwards.");
            lastTimestamp = now;
            return now;
        }

        private long AddDurationSaturated(long timestamp, TimeSpan duration)
        {
            double units = duration.TotalSeconds * clock.Frequency;
            if (double.IsInfinity(units) || units >= long.MaxValue)
                return long.MaxValue;
            long delta = (long)Math.Ceiling(units);
            if (delta <= 0)
                return timestamp;
            return timestamp > long.MaxValue - delta
                ? long.MaxValue
                : timestamp + delta;
        }

        private static bool IsActivePhase(ReconnectPhase value) =>
            value == ReconnectPhase.WaitingToRetry ||
            value == ReconnectPhase.Connecting ||
            value == ReconnectPhase.AwaitingCompletion;

        private static long IncrementGeneration(long generation) =>
            generation == long.MaxValue ? 1 : generation + 1;

        private static long Min(long first, long second) =>
            first < second ? first : second;
    }
}
