using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;

namespace TimberNet
{
    /// <summary>
    /// Adapts complete, ordered packets to blocking byte-stream reads while
    /// enforcing a hard upper bound on unread data.
    /// </summary>
    public sealed class PacketByteStream
    {
        private readonly Queue<byte[]> packets = new Queue<byte[]>();
        private readonly object sync = new object();
        private readonly int maximumBufferedBytes;

        private byte[]? currentPacket;
        private int currentOffset;
        private int bufferedBytes;
        private bool closed;

        public PacketByteStream(int maximumBufferedBytes)
        {
            if (maximumBufferedBytes <= 0)
                throw new ArgumentOutOfRangeException(nameof(maximumBufferedBytes));

            this.maximumBufferedBytes = maximumBufferedBytes;
        }

        public int MaximumBufferedBytes => maximumBufferedBytes;

        public int BufferedBytes
        {
            get
            {
                lock (sync)
                {
                    return bufferedBytes;
                }
            }
        }

        public bool IsClosed
        {
            get
            {
                lock (sync)
                {
                    return closed;
                }
            }
        }

        /// <summary>
        /// Enqueues a packet and takes ownership of its byte array. Empty packets
        /// are rejected because a zero-byte stream read represents end-of-stream.
        /// </summary>
        public bool TryEnqueue(byte[] packet)
        {
            if (packet == null)
                throw new ArgumentNullException(nameof(packet));
            if (packet.Length == 0)
                return false;

            lock (sync)
            {
                if (closed || packet.Length > maximumBufferedBytes - bufferedBytes)
                    return false;

                packets.Enqueue(packet);
                bufferedBytes += packet.Length;
                Monitor.PulseAll(sync);
                return true;
            }
        }

        public int Read(byte[] buffer, int offset, int count)
        {
            ValidateBufferArguments(buffer, offset, count);
            if (count == 0)
                return 0;

            lock (sync)
            {
                while (!closed && currentPacket == null && packets.Count == 0)
                {
                    Monitor.Wait(sync);
                }

                if (closed)
                    throw new IOException("Packet stream is closed.");

                if (currentPacket == null)
                {
                    currentPacket = packets.Dequeue();
                    currentOffset = 0;
                }

                int bytesToCopy = Math.Min(count, currentPacket.Length - currentOffset);
                Array.Copy(currentPacket, currentOffset, buffer, offset, bytesToCopy);
                currentOffset += bytesToCopy;
                bufferedBytes -= bytesToCopy;

                if (currentOffset == currentPacket.Length)
                {
                    currentPacket = null;
                    currentOffset = 0;
                }

                return bytesToCopy;
            }
        }

        public void Close()
        {
            lock (sync)
            {
                if (closed)
                    return;

                closed = true;
                packets.Clear();
                currentPacket = null;
                currentOffset = 0;
                bufferedBytes = 0;
                Monitor.PulseAll(sync);
            }
        }

        private static void ValidateBufferArguments(byte[] buffer, int offset, int count)
        {
            if (buffer == null)
                throw new ArgumentNullException(nameof(buffer));
            if (offset < 0)
                throw new ArgumentOutOfRangeException(nameof(offset));
            if (count < 0)
                throw new ArgumentOutOfRangeException(nameof(count));
            if (offset > buffer.Length - count)
                throw new ArgumentException("Offset and count exceed the buffer length.");
        }
    }
}
