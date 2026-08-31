using System;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace TimberNet
{
    public class TCPClientWrapper : ISocketStream
    {
        public readonly string? address;
        public readonly int port;
        private readonly TcpClient client;
        private readonly object lifecycleLock = new object();
        private int closed;

        public int MaxChunkSize => 8192 * 4; // 32K
        // TCP already provides flow control and backpressure. Artificially
        // throttling save transfers here made LAN joining needlessly slow.
        public int MaxBytesPerSecond => int.MaxValue;

        public string? Name => null;

        public TCPClientWrapper(string address, int port) 
        {
            client = new TcpClient();
            this.address = address ?? throw new ArgumentNullException(nameof(address));
            this.port = port;
        }

        public TCPClientWrapper(TcpClient client)
        {
            this.client = client ?? throw new ArgumentNullException(nameof(client));
            try
            {
                ConfigureSocket();
            }
            catch
            {
                Interlocked.Exchange(ref closed, 1);
                client.Dispose();
                throw;
            }
            address = null;
            port = 0;
        }

        public bool Connected => Volatile.Read(ref closed) == 0 && client.Connected;


        public async Task ConnectAsync()
        {
            ThrowIfClosed();
            if (address == null)
            {
                throw new Exception("Client was initialized without an address.");
            }
            await client.ConnectAsync(address, port).ConfigureAwait(false);
            try
            {
                lock (lifecycleLock)
                {
                    ThrowIfClosed();
                    ConfigureSocket();
                }
            }
            catch
            {
                Close();
                throw;
            }
        }

        private void ConfigureSocket()
        {
            client.NoDelay = true;
            client.Client.SetSocketOption(
                SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
        }

        public void Close()
        {
            lock (lifecycleLock)
            {
                if (Interlocked.Exchange(ref closed, 1) != 0)
                    return;

                // Disposing TcpClient directly is important here. GetStream() throws
                // before a connection completes, which previously skipped Close() and
                // allowed the timed-out ConnectAsync operation to survive.
                client.Dispose();
            }
        }

        public int Read(byte[] buffer, int offset, int count)
        {
            NetworkStream stream = GetConnectedStream();
            try
            {
                return stream.Read(buffer, offset, count);
            }
            catch (Exception exception) when (IsClosedStreamFailure(exception))
            {
                throw new IOException("TCP connection is closed.", exception);
            }
        }

        public void Write(byte[] buffer, int offset, int count)
        {
            if (count > MaxChunkSize)
            {
                throw new ArgumentException($"Count {count} exceeds max chunk size {MaxChunkSize}");
            }
            NetworkStream stream = GetConnectedStream();
            try
            {
                stream.Write(buffer, offset, count);
            }
            catch (Exception exception) when (IsClosedStreamFailure(exception))
            {
                throw new IOException("TCP connection is closed.", exception);
            }
        }

        /// <summary>
        /// Close() disposes the TcpClient while a transfer is already parked in
        /// the NetworkStream we handed out. A disposed stream reports that as
        /// ObjectDisposedException, or as InvalidOperationException once dispose
        /// has cleared its readable/writable flags. Callers reasonably expect a
        /// closed connection to surface as an IOException like every other
        /// transport here, so normalize it.
        /// </summary>
        private bool IsClosedStreamFailure(Exception exception)
        {
            if (Volatile.Read(ref closed) == 0)
                return false;
            return exception is ObjectDisposedException ||
                exception is InvalidOperationException;
        }

        private void ThrowIfClosed()
        {
            if (Volatile.Read(ref closed) != 0)
                throw new ObjectDisposedException(nameof(TCPClientWrapper));
        }

        private NetworkStream GetConnectedStream()
        {
            lock (lifecycleLock)
            {
                ThrowIfClosed();
                if (!client.Connected)
                    throw new InvalidOperationException("Client is not connected");
                return client.GetStream();
            }
        }
    }
}
