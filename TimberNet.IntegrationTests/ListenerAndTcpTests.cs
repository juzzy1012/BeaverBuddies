using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using TimberNet;

internal static class ListenerAndTcpTests
{
    public static IEnumerable<TestCase> Cases()
    {
        yield return TestCase.Sync("packet-stream", "preserves packet bytes across partial reads",
            PacketStreamPreservesBytes);
        yield return TestCase.Sync("packet-stream", "zero-count read never blocks",
            PacketStreamZeroCountRead);
        yield return TestCase.Sync("packet-stream", "enforces and releases byte capacity",
            PacketStreamCapacity);
        yield return new TestCase("packet-stream", "close wakes blocked readers",
            PacketStreamCloseWakesReader);
        yield return new TestCase("packet-stream", "producer consumer stress preserves order",
            PacketStreamProducerConsumerStress);

        yield return TestCase.Sync("listener", "accept before start is rejected",
            MultiListenerRejectsAcceptBeforeStart);
        yield return TestCase.Sync("listener", "partial start retains healthy fallback",
            MultiListenerFallsBackAfterStartFailure);
        yield return TestCase.Sync("listener", "all start failures are aggregated",
            MultiListenerAggregatesStartFailures);
        yield return new TestCase("listener", "concurrent accepts return unique sockets",
            MultiListenerConcurrentAccepts);
        yield return new TestCase("listener", "transient child failure is retried",
            MultiListenerRetriesTransientFailure);
        yield return new TestCase("listener", "stop wakes blocked accepts",
            MultiListenerStopWakesAccept);
        yield return new TestCase("listener", "stop closes queued sockets",
            MultiListenerStopClosesQueuedSocket);
        yield return TestCase.Sync("listener", "stop failure cannot strand sibling transport",
            MultiListenerContinuesStoppingAfterFailure);
        yield return TestCase.Sync("listener", "lifecycle calls are idempotent",
            MultiListenerLifecycleIsIdempotent);

        yield return new TestCase("tcp", "close before connect permanently disposes wrapper",
            TcpCloseBeforeConnect);
        yield return new TestCase("tcp", "IPv4 loopback preserves a large byte stream",
            TcpLoopbackIntegrity);
        yield return new TestCase("tcp", "IPv6 loopback connects when supported",
            TcpIpv6Loopback);
        yield return new TestCase("tcp", "connect-close races cannot resurrect connection",
            TcpConnectCloseRace);
        yield return new TestCase("tcp", "close wakes a blocked read",
            TcpCloseWakesRead);
        yield return new TestCase("tcp", "chunk limit and closed-state guards are enforced",
            TcpContractGuards);
    }

    private static void PacketStreamPreservesBytes(TestContext context)
    {
        var stream = new PacketByteStream(16);
        context.True(stream.TryEnqueue(new byte[] { 1, 2, 3 }), "first packet accepted");
        context.True(stream.TryEnqueue(new byte[] { 4, 5 }), "second packet accepted");
        context.Equal(5, stream.BufferedBytes, "initial buffered byte count");

        byte[] output = Enumerable.Repeat((byte)0xEE, 8).ToArray();
        context.Equal(2, stream.Read(output, 2, 2), "partial first read length");
        context.SequenceEqual(new byte[] { 0xEE, 0xEE, 1, 2, 0xEE, 0xEE, 0xEE, 0xEE },
            output, "destination offset honored");
        context.Equal(1, stream.Read(output, 4, 4), "first packet remainder length");
        context.Equal(2, stream.Read(output, 5, 3), "second packet length");
        context.SequenceEqual(new byte[] { 1, 2, 3, 4, 5 }, output.Skip(2).Take(5),
            "packet order and contents");
        context.Equal(0, stream.BufferedBytes, "buffered bytes after reads");

        context.Throws<ArgumentNullException>(() => stream.Read(null!, 0, 0));
        context.Throws<ArgumentOutOfRangeException>(() => stream.Read(output, -1, 1));
        context.Throws<ArgumentOutOfRangeException>(() => stream.Read(output, 0, -1));
        context.Throws<ArgumentException>(() => stream.Read(output, 7, 2));
        context.Throws<ArgumentNullException>(() => stream.TryEnqueue(null!));
        context.False(stream.TryEnqueue(Array.Empty<byte>()), "empty packets are rejected");
    }

    private static void PacketStreamZeroCountRead(TestContext context)
    {
        var stream = new PacketByteStream(1);
        Task<int> read = Task.Run(() => stream.Read(Array.Empty<byte>(), 0, 0));
        context.Eventually(() => read.IsCompleted, "zero-count read completed immediately");
        context.Equal(0, read.GetAwaiter().GetResult(), "zero-count result");
    }

    private static void PacketStreamCapacity(TestContext context)
    {
        var stream = new PacketByteStream(4);
        context.True(stream.TryEnqueue(new byte[] { 1, 2, 3, 4 }), "exact capacity accepted");
        context.False(stream.TryEnqueue(new byte[] { 5 }), "overflow rejected");

        byte[] output = new byte[4];
        context.Equal(2, stream.Read(output, 0, 2), "capacity release read");
        context.Equal(2, stream.BufferedBytes, "unread capacity accounting");
        context.True(stream.TryEnqueue(new byte[] { 5, 6 }), "released capacity reused");
        context.False(stream.TryEnqueue(new byte[] { 7 }), "new exact capacity enforced");

        stream.Close();
        context.True(stream.IsClosed, "stream closed state");
        context.Equal(0, stream.BufferedBytes, "close releases queued data");
        context.False(stream.TryEnqueue(new byte[] { 8 }), "closed stream rejects packets");
        context.Throws<IOException>(() => stream.Read(output, 0, 1), "closed read");
    }

    private static async Task PacketStreamCloseWakesReader(TestContext context)
    {
        var stream = new PacketByteStream(16);
        var entered = new ManualResetEventSlim(false);
        Task read = Task.Run(() =>
        {
            entered.Set();
            context.Throws<IOException>(() => stream.Read(new byte[1], 0, 1));
        });
        context.True(entered.Wait(TimeSpan.FromSeconds(1)), "reader entered");
        stream.Close();
        await read.WaitAsync(context.CancellationToken).ConfigureAwait(false);
    }

    private static async Task PacketStreamProducerConsumerStress(TestContext context)
    {
        const int packetCount = 500;
        var stream = new PacketByteStream(256);
        byte[][] packets = Enumerable.Range(0, packetCount)
            .Select(index => Enumerable.Range(0, context.Random.Next(1, 33))
                .Select(offset => unchecked((byte)(index * 31 + offset)))
                .ToArray())
            .ToArray();
        byte[] expected = packets.SelectMany(packet => packet).ToArray();
        byte[] actual = new byte[expected.Length];

        Task producer = Task.Run(() =>
        {
            foreach (byte[] packet in packets)
            {
                while (!stream.TryEnqueue(packet))
                {
                    context.CancellationToken.ThrowIfCancellationRequested();
                    Thread.Yield();
                }
            }
        });
        Task consumer = Task.Run(() =>
        {
            int offset = 0;
            while (offset < actual.Length)
            {
                int requested = Math.Min(context.Random.Next(1, 65), actual.Length - offset);
                offset += stream.Read(actual, offset, requested);
            }
        });

        await Task.WhenAll(producer, consumer)
            .WaitAsync(context.CancellationToken).ConfigureAwait(false);
        context.SequenceEqual(expected, actual, "stress byte order");
        context.Equal(0, stream.BufferedBytes, "stress buffer drained");
        stream.Close();
    }

    private static void MultiListenerRejectsAcceptBeforeStart(TestContext context)
    {
        var child = new QueueListener();
        var listener = new MultiSocketListener(child);
        context.Throws<InvalidOperationException>(() => listener.AcceptClient());
        listener.Stop();
    }

    private static void MultiListenerFallsBackAfterStartFailure(TestContext context)
    {
        var failed = new StartFailingListener();
        var healthy = new QueueListener();
        var listener = new MultiSocketListener(failed, healthy);
        listener.Start();
        context.Equal(1, listener.StartFailures.Count(), "recorded start failures");
        context.Equal(1, failed.StopCount, "failed child cleanup count");
        context.Equal(healthy, listener.GetListener<QueueListener>(), "active fallback lookup");
        listener.Stop();
        context.Equal(1, healthy.StopCount, "healthy fallback stopped");
    }

    private static void MultiListenerAggregatesStartFailures(TestContext context)
    {
        var first = new StartFailingListener();
        var second = new StartFailingListener();
        var listener = new MultiSocketListener(first, second);
        AggregateException exception = context.Throws<AggregateException>(() => listener.Start());
        context.Equal(2, exception.InnerExceptions.Count, "aggregate failure count");
        context.Equal(1, first.StopCount, "first failed child cleanup");
        context.Equal(1, second.StopCount, "second failed child cleanup");
        listener.Stop();
    }

    private static async Task MultiListenerConcurrentAccepts(TestContext context)
    {
        const int count = 12;
        var child = new QueueListener();
        var expected = Enumerable.Range(0, count)
            .Select(index => new TrackingSocket(index.ToString()))
            .ToArray();
        foreach (TrackingSocket socket in expected)
            child.Queue(socket);

        var listener = new MultiSocketListener(child);
        listener.Start();
        try
        {
            Task<ISocketStream>[] accepts = Enumerable.Range(0, count)
                .Select(_ => Task.Run(listener.AcceptClient))
                .ToArray();
            ISocketStream[] actual = await Task.WhenAll(accepts)
                .WaitAsync(context.CancellationToken).ConfigureAwait(false);
            context.Equal(count, actual.Distinct().Count(), "unique accepted sockets");
            context.SequenceEqual(expected.Select(socket => socket.Name).OrderBy(name => name),
                actual.Select(socket => socket.Name).OrderBy(name => name), "accepted socket set");
        }
        finally
        {
            listener.Stop();
        }
    }

    private static async Task MultiListenerRetriesTransientFailure(TestContext context)
    {
        var socket = new TrackingSocket("after-failures");
        var child = new TransientFailingListener(2, socket);
        var listener = new MultiSocketListener(child);
        listener.Start();
        try
        {
            ISocketStream accepted = await Task.Run(listener.AcceptClient)
                .WaitAsync(context.CancellationToken).ConfigureAwait(false);
            context.Equal(socket, accepted, "socket after transient failures");
            context.True(child.AcceptCount >= 3, "transient failures were retried");
        }
        finally
        {
            listener.Stop();
        }
    }

    private static async Task MultiListenerStopWakesAccept(TestContext context)
    {
        var child = new QueueListener();
        var listener = new MultiSocketListener(child);
        listener.Start();
        Task<ISocketStream> accept = Task.Run(listener.AcceptClient);
        context.Eventually(() => child.AcceptCount > 0, "child accept blocked");
        listener.Stop();
        await context.ThrowsAsync<OperationCanceledException>(
            async () => await accept.ConfigureAwait(false), "blocked outer accept cancellation");
        context.Equal(1, child.StopCount, "blocked child stopped");
    }

    private static async Task MultiListenerStopClosesQueuedSocket(TestContext context)
    {
        var first = new TrackingSocket("claimed");
        var queued = new TrackingSocket("queued");
        var child = new QueueListener();
        child.Queue(first);
        child.Queue(queued);
        var listener = new MultiSocketListener(child);
        listener.Start();

        ISocketStream claimed = await Task.Run(listener.AcceptClient)
            .WaitAsync(context.CancellationToken).ConfigureAwait(false);
        context.Equal(first, claimed, "first socket ownership transferred");
        context.Eventually(() => child.AcceptCount >= 2, "second socket reached multiplexer queue");
        listener.Stop();
        context.Equal(0, first.CloseCount, "claimed socket remains caller-owned");
        context.Equal(1, queued.CloseCount, "queued socket closed on stop");
        first.Close();
    }

    private static void MultiListenerContinuesStoppingAfterFailure(TestContext context)
    {
        var throwing = new StopThrowingListener();
        var sibling = new QueueListener();
        var listener = new MultiSocketListener(throwing, sibling);
        listener.Start();
        listener.Stop();
        context.Equal(1, throwing.StopCount, "throwing child stop attempted");
        context.Equal(1, sibling.StopCount, "sibling stopped after exception");
    }

    private static void MultiListenerLifecycleIsIdempotent(TestContext context)
    {
        var child = new QueueListener();
        var listener = new MultiSocketListener(child);
        listener.Start();
        listener.Start();
        context.Equal(1, child.StartCount, "child started once");
        listener.Stop();
        listener.Stop();
        context.Equal(1, child.StopCount, "child stopped once");
        context.Throws<InvalidOperationException>(() => listener.Start(), "start after stop");
    }

    private static async Task TcpCloseBeforeConnect(TestContext context)
    {
        var wrapper = new TCPClientWrapper("127.0.0.1", 1);
        wrapper.Close();
        wrapper.Close();
        context.False(wrapper.Connected, "closed wrapper connection state");
        await context.ThrowsAsync<ObjectDisposedException>(
            () => wrapper.ConnectAsync(), "connect after close");
        context.Throws<ObjectDisposedException>(
            () => wrapper.Read(new byte[1], 0, 1), "read after close");
        context.Throws<ObjectDisposedException>(
            () => wrapper.Write(new byte[1], 0, 1), "write after close");
    }

    private static async Task TcpLoopbackIntegrity(TestContext context)
    {
        TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var client = new TCPClientWrapper("127.0.0.1", port);
        TCPClientWrapper? server = null;
        try
        {
            Task<TcpClient> accepting = listener.AcceptTcpClientAsync();
            await client.ConnectAsync().WaitAsync(context.CancellationToken).ConfigureAwait(false);
            TcpClient accepted = await accepting.WaitAsync(context.CancellationToken)
                .ConfigureAwait(false);
            server = new TCPClientWrapper(accepted);
            context.True(accepted.NoDelay, "accepted socket NoDelay enabled");
            context.Equal(1, Convert.ToInt32(accepted.Client.GetSocketOption(
                SocketOptionLevel.Socket, SocketOptionName.KeepAlive)),
                "accepted socket keepalive enabled");

            byte[] payload = new byte[256 * 1024];
            context.Random.NextBytes(payload);
            Task sender = Task.Run(() =>
            {
                for (int offset = 0; offset < payload.Length; offset += client.MaxChunkSize)
                {
                    int length = Math.Min(client.MaxChunkSize, payload.Length - offset);
                    client.Write(payload, offset, length);
                }
            });
            byte[] received = ((ISocketStream)server).ReadUntilComplete(payload.Length);
            await sender.WaitAsync(context.CancellationToken).ConfigureAwait(false);
            context.SequenceEqual(payload, received, "large TCP payload");
        }
        finally
        {
            server?.Close();
            client.Close();
            listener.Stop();
        }
    }

    private static async Task TcpIpv6Loopback(TestContext context)
    {
        if (!Socket.OSSupportsIPv6)
            return;

        var listener = new TcpListener(IPAddress.IPv6Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var client = new TCPClientWrapper("::1", port);
        TCPClientWrapper? server = null;
        try
        {
            Task<TcpClient> accepting = listener.AcceptTcpClientAsync();
            await client.ConnectAsync().WaitAsync(context.CancellationToken).ConfigureAwait(false);
            server = new TCPClientWrapper(await accepting.WaitAsync(context.CancellationToken)
                .ConfigureAwait(false));
            client.Write(new byte[] { 0x42 }, 0, 1);
            byte[] received = ((ISocketStream)server).ReadUntilComplete(1);
            context.Equal((byte)0x42, received[0], "IPv6 payload");
        }
        finally
        {
            server?.Close();
            client.Close();
            listener.Stop();
        }
    }

    private static async Task TcpConnectCloseRace(TestContext context)
    {
        for (int iteration = 0; iteration < 50; iteration++)
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            int port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var wrapper = new TCPClientWrapper("127.0.0.1", port);
            try
            {
                Task connecting = wrapper.ConnectAsync();
                wrapper.Close();
                try
                {
                    await connecting.WaitAsync(context.CancellationToken).ConfigureAwait(false);
                }
                catch (ObjectDisposedException)
                {
                }
                catch (SocketException)
                {
                }
                context.False(wrapper.Connected,
                    $"connection remained closed after race {iteration}");
            }
            finally
            {
                wrapper.Close();
                listener.Stop();
            }
        }
    }

    private static async Task TcpCloseWakesRead(TestContext context)
    {
        (TCPClientWrapper client, TCPClientWrapper server, TcpListener listener) =
            await ConnectedPair(context).ConfigureAwait(false);
        try
        {
            var entered = new ManualResetEventSlim(false);
            Task read = Task.Run(() =>
            {
                entered.Set();
                try
                {
                    server.Read(new byte[1], 0, 1);
                }
                catch (IOException)
                {
                }
                catch (ObjectDisposedException)
                {
                }
            });
            context.True(entered.Wait(TimeSpan.FromSeconds(1)), "TCP reader entered");
            server.Close();
            await read.WaitAsync(context.CancellationToken).ConfigureAwait(false);
        }
        finally
        {
            server.Close();
            client.Close();
            listener.Stop();
        }
    }

    private static async Task TcpContractGuards(TestContext context)
    {
        (TCPClientWrapper client, TCPClientWrapper server, TcpListener listener) =
            await ConnectedPair(context).ConfigureAwait(false);
        try
        {
            byte[] oversized = new byte[client.MaxChunkSize + 1];
            context.Throws<ArgumentException>(
                () => client.Write(oversized, 0, oversized.Length), "TCP max chunk");
            client.Close();
            context.Throws<ObjectDisposedException>(
                () => client.Write(new byte[1], 0, 1), "TCP closed write");
            context.Throws<ObjectDisposedException>(
                () => client.Read(new byte[1], 0, 1), "TCP closed read");
        }
        finally
        {
            server.Close();
            client.Close();
            listener.Stop();
        }
    }

    private static async Task<(TCPClientWrapper Client, TCPClientWrapper Server, TcpListener Listener)>
        ConnectedPair(TestContext context)
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        var client = new TCPClientWrapper("127.0.0.1", port);
        Task<TcpClient> accepting = listener.AcceptTcpClientAsync();
        await client.ConnectAsync().WaitAsync(context.CancellationToken).ConfigureAwait(false);
        TcpClient accepted = await accepting.WaitAsync(context.CancellationToken)
            .ConfigureAwait(false);
        return (client, new TCPClientWrapper(accepted), listener);
    }

    private sealed class TrackingSocket : ISocketStream
    {
        private int closed;

        public TrackingSocket(string name) => Name = name;

        public int CloseCount { get; private set; }
        public bool Connected => Volatile.Read(ref closed) == 0;
        public string Name { get; }
        public int MaxChunkSize => 1024;
        public int MaxBytesPerSecond => int.MaxValue;
        public Task ConnectAsync() => Task.CompletedTask;
        public int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public void Close()
        {
            if (Interlocked.Exchange(ref closed, 1) == 0)
                CloseCount++;
        }
    }

    private sealed class QueueListener : ISocketListener
    {
        private readonly ConcurrentQueue<ISocketStream> sockets = new();
        private readonly SemaphoreSlim available = new(0);
        private readonly CancellationTokenSource stopped = new();

        public int StartCount { get; private set; }
        public int StopCount { get; private set; }
        public int AcceptCount;

        public void Queue(ISocketStream socket)
        {
            sockets.Enqueue(socket);
            available.Release();
        }

        public void Start() => StartCount++;

        public ISocketStream AcceptClient()
        {
            Interlocked.Increment(ref AcceptCount);
            available.Wait(stopped.Token);
            if (!sockets.TryDequeue(out ISocketStream? socket))
                throw new InvalidOperationException("Fake listener signal had no socket.");
            return socket;
        }

        public void Stop()
        {
            if (StopCount++ == 0)
                stopped.Cancel();
        }
    }

    private sealed class StartFailingListener : ISocketListener
    {
        public int StopCount { get; private set; }
        public void Start() => throw new IOException("simulated start failure");
        public ISocketStream AcceptClient() => throw new NotSupportedException();
        public void Stop() => StopCount++;
    }

    private sealed class TransientFailingListener : ISocketListener
    {
        private readonly int failures;
        private readonly ISocketStream socket;
        private readonly ManualResetEventSlim stopped = new(false);

        public TransientFailingListener(int failures, ISocketStream socket)
        {
            this.failures = failures;
            this.socket = socket;
        }

        public int AcceptCount;
        public void Start() { }
        public ISocketStream AcceptClient()
        {
            int attempt = Interlocked.Increment(ref AcceptCount);
            if (attempt <= failures)
                throw new IOException("simulated transient accept failure");
            if (attempt == failures + 1)
                return socket;
            stopped.Wait();
            throw new IOException("listener stopped");
        }
        public void Stop() => stopped.Set();
    }

    private sealed class StopThrowingListener : ISocketListener
    {
        public int StopCount { get; private set; }
        public void Start() { }
        public ISocketStream AcceptClient() => throw new NotSupportedException();
        public void Stop()
        {
            StopCount++;
            throw new IOException("simulated stop failure");
        }
    }
}
