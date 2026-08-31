using System;
using System.IO;
using System.Threading.Tasks;

namespace TimberNet
{
    public interface ISocketStream
    {
        bool Connected { get; }

        string? Name { get; }

        /// <summary>
        /// Stable, unique identifier for the remote peer, used to recognize that
        /// a new connection supersedes a lingering one from the same peer.
        /// Null - the default - means this transport cannot identify its peer,
        /// and no connection will ever be treated as superseding another.
        /// Deliberately not defaulted to <see cref="Name"/>: a display name is
        /// neither unique nor stable, and a collision would evict a live peer.
        /// </summary>
        string? PeerIdentity => null;

        int MaxChunkSize { get; }
        int MaxBytesPerSecond { get; }

        /// <summary>
        /// True when the transport can observe its own outbound backlog. Bulk
        /// transfers then wait on <see cref="WaitForWriteCapacity"/> instead of
        /// pacing blindly against <see cref="MaxBytesPerSecond"/>.
        /// </summary>
        bool SupportsWriteBackpressure => false;

        /// <summary>
        /// Blocks until the transport can accept another chunk, or until
        /// <paramref name="timeout"/> elapses. Returns false if the backlog did
        /// not drain in time. Only called when
        /// <see cref="SupportsWriteBackpressure"/> is true.
        /// </summary>
        bool WaitForWriteCapacity(TimeSpan timeout) => true;

        int Read(byte[] buffer, int offset, int count);
        void Write(byte[] buffer, int offset, int count);
        void Close();
        Task ConnectAsync();

        public byte[] ReadUntilComplete(int count)
        {
            if (count < 0)
                throw new ArgumentOutOfRangeException(nameof(count), "Count cannot be negative.");

            byte[] bytes = new byte[count];
            ReadUntilComplete(bytes, count);
            return bytes;
        }

        public void ReadUntilComplete(byte[] buffer, int count)
        {
            if (buffer == null)
                throw new ArgumentNullException(nameof(buffer));
            if (count < 0 || count > buffer.Length)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(count), count, $"Count must be between 0 and {buffer.Length}.");
            }

            int totalBytesRead = 0;
            while (totalBytesRead < count)
            {
                int remaining = count - totalBytesRead;
                int bytesRead = Read(buffer, totalBytesRead, remaining);
                if (bytesRead == 0)
                {
                    throw new IOException("Unexpected end of stream.");
                }
                if (bytesRead < 0 || bytesRead > remaining)
                {
                    throw new IOException(
                        $"Socket returned invalid read count {bytesRead}; requested 1-{remaining} bytes.");
                }
                totalBytesRead += bytesRead;
            }
        }
    }
}
