using System;
using System.Collections.Generic;

namespace TimberNet
{
    /// <summary>
    /// Keeps a bounded diagnostic prefix while fingerprinting the complete
    /// ordered sequence. This preserves divergence detection without retaining
    /// an unbounded number of per-action strings.
    /// </summary>
    public sealed class BoundedTraceBuffer
    {
        public const int DEFAULT_MAXIMUM_DETAILS = 2048;
        public const int DEFAULT_MAXIMUM_MESSAGE_CHARS = 4096;

        private const ulong FnvOffsetBasis = 14695981039346656037UL;
        private const ulong FnvPrime = 1099511628211UL;

        private readonly List<BoundedTraceEntry> entries;
        private readonly int maximumDetails;
        private readonly int maximumMessageChars;
        private ulong digest = FnvOffsetBasis;

        public BoundedTraceBuffer(
            int maximumDetails = DEFAULT_MAXIMUM_DETAILS,
            int maximumMessageChars = DEFAULT_MAXIMUM_MESSAGE_CHARS)
        {
            if (maximumDetails <= 0)
                throw new ArgumentOutOfRangeException(nameof(maximumDetails));
            if (maximumMessageChars <= 0)
                throw new ArgumentOutOfRangeException(nameof(maximumMessageChars));
            this.maximumDetails = maximumDetails;
            this.maximumMessageChars = maximumMessageChars;
            entries = new List<BoundedTraceEntry>(Math.Min(maximumDetails, 256));
        }

        public IReadOnlyList<BoundedTraceEntry> Entries => entries;
        public int TotalCount { get; private set; }
        public ulong Digest => digest;
        public int OmittedCount => TotalCount - entries.Count;

        public void Add(string? message, string callSite)
        {
            digest = AddMessage(digest, message);
            TotalCount++;
            if (entries.Count >= maximumDetails)
                return;

            string? storedMessage = message;
            if (storedMessage != null && storedMessage.Length > maximumMessageChars)
                storedMessage = storedMessage.Substring(0, maximumMessageChars) + "…";
            entries.Add(new BoundedTraceEntry(storedMessage, callSite));
        }

        private static ulong AddMessage(ulong value, string? message)
        {
            uint length = message == null ? uint.MaxValue : (uint)message.Length;
            value = AddByte(value, (byte)length);
            value = AddByte(value, (byte)(length >> 8));
            value = AddByte(value, (byte)(length >> 16));
            value = AddByte(value, (byte)(length >> 24));
            if (message == null)
                return value;

            foreach (char character in message)
            {
                value = AddByte(value, (byte)character);
                value = AddByte(value, (byte)(character >> 8));
            }
            return value;
        }

        private static ulong AddByte(ulong value, byte item)
        {
            return unchecked((value ^ item) * FnvPrime);
        }
    }

    public readonly struct BoundedTraceEntry
    {
        public BoundedTraceEntry(string? message, string callSite)
        {
            Message = message;
            CallSite = callSite;
        }

        public string? Message { get; }
        public string CallSite { get; }
    }
}
