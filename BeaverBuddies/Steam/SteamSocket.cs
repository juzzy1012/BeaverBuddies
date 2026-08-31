using Steamworks;
using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using TimberNet;

namespace BeaverBuddies.Steam
{
    public class SteamSocket : ISocketStream, ISteamPacketReceiver
    {
        // Ceiling for bulk transfers. This is a safety cap, not the pacing
        // mechanism: GetP2PSessionState below reports Steam's real backlog, so
        // a healthy link runs at line rate and only backs off when Steam is
        // actually behind. The cap still bounds how fast we can outrun the
        // receiver, whose read buffer is MAX_BUFFERED_BYTES.
        const int BYTES_PER_SECOND = 1024 * 1024 * 2; // 2MB/s
        // Note this doesn't affect the theoretical issue of multiple
        // events being sent in a single packet - this could split them up
        // but that's fine. So we just choose a moderate size.
        const int MAX_CHUNK_SIZE = 1024 * 8; // 8KB
        const int MAX_BUFFERED_BYTES = 1024 * 1024 * 16; // 16MB
        // Steam documents roughly 1MB of reliable buffering per session. Stay
        // well under it so a burst never trips Steam's own limit.
        const int MAX_QUEUED_SEND_BYTES = 1024 * 512; // 512KB
        const int BACKPRESSURE_POLL_MS = 2;

        public int MaxBytesPerSecond => BYTES_PER_SECOND;
        public int MaxChunkSize => MAX_CHUNK_SIZE;
        public bool SupportsWriteBackpressure => true;


        public string Name { get; private set; }

        // Name is a Steam persona: not unique and changeable. The account ID is
        // what identifies a reconnecting player.
        public string PeerIdentity => friendID.m_SteamID.ToString();

        public readonly CSteamID friendID;
        //public readonly CSteamID lobbyID;

        private readonly PacketByteStream readBuffer =
            new PacketByteStream(MAX_BUFFERED_BYTES);
        private readonly object lifecycleLock = new object();
        private int connected;
        private int closed;

        private SteamPacketListener packetListener;

        public SteamSocket(CSteamID friendID, bool autoconnect = false)
        {
            this.friendID = friendID;
            Name = SteamFriends.GetFriendPersonaName(friendID);
            connected = autoconnect ? 1 : 0;
            // Both inbound and outbound sockets must observe session failures.
            // Otherwise a host-side Steam read can remain blocked forever after
            // P2PSessionConnectFail_t.
            SteamOverlayConnectionService.PeerDisconnected += OnPeerDisconnected;
        }

        public bool Connected => Volatile.Read(ref connected) != 0;

        public void RegisterSteamPacketListener(SteamPacketListener listener)
        {
            if (listener == null)
                throw new ArgumentNullException(nameof(listener));

            lock (lifecycleLock)
            {
                if (Volatile.Read(ref closed) != 0)
                    throw new IOException("Steam connection is closed.");
                if (ReferenceEquals(packetListener, listener))
                    return;
                if (packetListener != null)
                    throw new InvalidOperationException(
                        "The Steam socket is already registered with another listener.");

                packetListener = listener;
                if (!listener.TryRegisterSocket(this))
                {
                    packetListener = null;
                    Interlocked.Exchange(ref connected, 0);
                    Interlocked.Exchange(ref closed, 1);
                    readBuffer.Close();
                    SteamOverlayConnectionService.PeerDisconnected -= OnPeerDisconnected;
                    throw new InvalidOperationException(
                        $"A Steam connection for {friendID} is already registered.");
                }
            }
        }

        public Task ConnectAsync()
        {
            bool sent;
            lock (lifecycleLock)
            {
                if (Volatile.Read(ref closed) != 0)
                    throw new IOException("Steam connection is closed.");
                if (Volatile.Read(ref connected) != 0)
                    return Task.CompletedTask;

                Plugin.Log("SteamSocket requested to connect!");
                // A dedicated control-channel packet makes reconnects work even
                // after the host creates a replacement lobby. It causes Steam to
                // raise P2PSessionRequest_t on the host without entering TimberNet's
                // ordered byte stream on channel 0.
                byte[] probe = { 0x42, 0x42 };
                sent = SteamNetworking.SendP2PPacket(
                    friendID, probe, (uint)probe.Length,
                    EP2PSend.k_EP2PSendReliable, 1);

                // Close() uses the same lock, so a close can no longer be
                // overwritten by this transition.
                if (sent)
                    Interlocked.Exchange(ref connected, 1);
            }

            if (sent)
                return Task.CompletedTask;

            Close();
            throw new IOException("Steam rejected the connection probe.");
        }

        public void Close()
        {
            SteamPacketListener listener;
            lock (lifecycleLock)
            {
                if (Interlocked.Exchange(ref closed, 1) != 0)
                    return;

                Interlocked.Exchange(ref connected, 0);
                listener = packetListener;
                packetListener = null;
            }

            readBuffer.Close();
            SteamOverlayConnectionService.PeerDisconnected -= OnPeerDisconnected;
            listener?.UnregisterSocket(this);
            SteamNetworking.CloseP2PSessionWithUser(friendID);
        }

        private void OnPeerDisconnected(CSteamID remoteSteamID)
        {
            if (remoteSteamID == friendID)
            {
                Close();
            }
        }

        /// <summary>
        /// Waits until Steam's outbound queue for this peer has drained below
        /// the safety threshold. Replaces a fixed per-chunk sleep, which paced
        /// every transfer at the worst case whether or not the link was busy.
        /// </summary>
        public bool WaitForWriteCapacity(TimeSpan timeout)
        {
            long deadline = Stopwatch.GetTimestamp() +
                (long)(timeout.TotalSeconds * Stopwatch.Frequency);
            while (true)
            {
                if (!Connected)
                    throw new IOException("Steam connection is closed.");
                if (GetQueuedSendBytes() <= MAX_QUEUED_SEND_BYTES)
                    return true;
                if (Stopwatch.GetTimestamp() >= deadline)
                    return false;
                Thread.Sleep(BACKPRESSURE_POLL_MS);
            }
        }

        private int GetQueuedSendBytes()
        {
            // No session state yet means Steam is not holding anything for us.
            if (!SteamNetworking.GetP2PSessionState(friendID, out P2PSessionState_t state))
                return 0;
            return state.m_nBytesQueuedForSend < 0 ? 0 : state.m_nBytesQueuedForSend;
        }

        public int Read(byte[] buffer, int offset, int count)
        {
            if (!Connected)
                throw new IOException("Steam connection is closed.");
            return readBuffer.Read(buffer, offset, count);
        }

        public void Write(byte[] buffer, int offset, int count)
        {
            ValidateBufferArguments(buffer, offset, count);
            if (count > MaxChunkSize)
            {
                throw new IOException($"Attempted to write {count} bytes, which exceeds the max chunk size of {MaxChunkSize} bytes.");
            }

            byte[] payload = buffer;
            if (offset != 0 || count != buffer.Length)
            {
                payload = new byte[count];
                Array.Copy(buffer, offset, payload, 0, count);
            }

            bool sent;
            lock (lifecycleLock)
            {
                if (Volatile.Read(ref closed) != 0 ||
                    Volatile.Read(ref connected) == 0)
                {
                    throw new IOException("Steam connection is closed.");
                }

                if (count == 0)
                    return;

                sent = SteamNetworking.SendP2PPacket(
                    friendID, payload, (uint)count, EP2PSend.k_EP2PSendReliable);
            }

            // Outside the lock, and only when tracing: this fires on every frame
            // of every tick, and Unity's logger does synchronous I/O.
            if (Settings.Debug)
                Plugin.Log($"SteamSocket sending {count} bytes");

            if (sent)
                return;

            Close();
            throw new IOException("Steam rejected the outgoing packet.");
        }

        public void ReceiveData(byte[] data)
        {
            if (!Connected)
                return;

            if (data == null || !readBuffer.TryEnqueue(data))
            {
                Plugin.LogWarning(
                    "Closing Steam connection after invalid or excessive queued packet data.");
                Close();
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
