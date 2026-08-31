using System.Collections.Concurrent;
using System.IO.Compression;
using System.Text;
using TimberNet;

internal static class CorePrimitiveTests
{
    private const string Category = "core-primitives";

    public static IEnumerable<TestCase> Cases()
    {
        yield return TestCase.Sync(Category, "compression round-trip table", CompressionRoundTripTable);
        yield return TestCase.Sync(Category, "compression input contracts", CompressionInputContracts);
        yield return TestCase.Sync(Category, "decompression boundaries", DecompressionBoundaries);
        yield return TestCase.Sync(Category, "strict UTF-8 decoding", StrictUtf8Decoding);
        yield return TestCase.Sync(Category, "malformed gzip rejection", MalformedGzipRejection);
        yield return TestCase.Sync(Category, "seeded compression fuzz", SeededCompressionFuzz);
        yield return TestCase.Sync(Category, "compression bomb limit", CompressionBombLimit);
        yield return TestCase.Sync(Category, "queue FIFO and count", QueueFifoAndCount);
        yield return new TestCase(Category, "queue cancellation preserves items", QueueCancellationPreservesItems);
        yield return new TestCase(Category, "queue wakes every waiter", QueueWakesEveryWaiter);
        yield return new TestCase(Category, "queue multi-producer multi-consumer", QueueMultiProducerConsumer);
        yield return TestCase.Sync(Category, "trace history is bounded and fingerprinted", TraceHistoryIsBounded);
        yield return TestCase.Sync(Category, "complete-read argument contracts", CompleteReadArgumentContracts);
        yield return TestCase.Sync(Category, "complete-read EOF boundaries", CompleteReadEofBoundaries);
        yield return TestCase.Sync(Category, "complete-read rejects invalid counts", CompleteReadRejectsInvalidCounts);
        yield return TestCase.Sync(Category, "seeded fragmented reads", SeededFragmentedReads);
    }

    private static void TraceHistoryIsBounded(TestContext context)
    {
        var first = new BoundedTraceBuffer(maximumDetails: 3, maximumMessageChars: 8);
        var same = new BoundedTraceBuffer(maximumDetails: 3, maximumMessageChars: 8);
        var reordered = new BoundedTraceBuffer(maximumDetails: 3, maximumMessageChars: 8);
        string[] messages = Enumerable.Range(0, 10_000)
            .Select(index => $"trace-{index:D5}-long-message")
            .ToArray();

        foreach (string message in messages)
        {
            first.Add(message, "site-a");
            same.Add(message, "site-b");
        }
        reordered.Add(messages[1], "site-a");
        reordered.Add(messages[0], "site-a");
        foreach (string message in messages.Skip(2))
            reordered.Add(message, "site-a");

        context.Equal(10_000, first.TotalCount);
        context.Equal(3, first.Entries.Count);
        context.Equal(9_997, first.OmittedCount);
        context.Equal("trace-00…", first.Entries[0].Message,
            "stored diagnostics should be length bounded");
        context.Equal("site-a", first.Entries[0].CallSite);
        context.Equal(first.Digest, same.Digest,
            "call-site labels must not alter the deterministic fingerprint");
        context.NotEqual(first.Digest, reordered.Digest,
            "the fingerprint must preserve trace order");
        context.Throws<ArgumentOutOfRangeException>(() => new BoundedTraceBuffer(0, 1));
        context.Throws<ArgumentOutOfRangeException>(() => new BoundedTraceBuffer(1, 0));
    }

    private static void CompressionRoundTripTable(TestContext context)
    {
        string[] values =
        {
            string.Empty,
            "plain ASCII",
            "line one\r\nline two\n\0tail",
            "é Ελληνικά 中文 العربية",
            "emoji: 😀 🦫 🏗️",
            new string('x', 64 * 1024),
        };

        foreach (string value in values)
        {
            byte[] compressed = CompressionUtils.Compress(value);
            context.Equal(value, CompressionUtils.Decompress(compressed),
                $"round trip for {value.Length} UTF-16 code units");
        }
    }

    private static void CompressionInputContracts(TestContext context)
    {
        const string value = "aé😀"; // Seven UTF-8 bytes.
        byte[] exact = CompressionUtils.Compress(value, 7);
        context.Equal(value, CompressionUtils.Decompress(exact, 7), "exact byte limit");

        context.Throws<InvalidDataException>(
            () => CompressionUtils.Compress(value, 6), "compression one byte over limit");
        context.Throws<ArgumentNullException>(
            () => CompressionUtils.Compress(null!), "null compression input");
        context.Throws<ArgumentOutOfRangeException>(
            () => CompressionUtils.Compress(value, 0), "zero compression limit");
        context.Throws<ArgumentOutOfRangeException>(
            () => CompressionUtils.Compress(value, -1), "negative compression limit");
        context.Throws<EncoderFallbackException>(
            () => CompressionUtils.Compress("\uD800"), "unpaired UTF-16 surrogate");
    }

    private static void DecompressionBoundaries(TestContext context)
    {
        byte[] compressed = CompressionUtils.Compress("aé😀");
        context.Equal("aé😀", CompressionUtils.Decompress(compressed, 7),
            "exact decompression limit");
        context.Throws<InvalidDataException>(
            () => CompressionUtils.Decompress(compressed, 6),
            "decompression one byte over limit");
        context.Throws<ArgumentNullException>(
            () => CompressionUtils.Decompress(null!), "null compressed input");
        context.Throws<ArgumentOutOfRangeException>(
            () => CompressionUtils.Decompress(compressed, 0), "zero decompression limit");
        context.Throws<ArgumentOutOfRangeException>(
            () => CompressionUtils.Decompress(compressed, -1), "negative decompression limit");

        byte[] empty = CompressionUtils.Compress(string.Empty, 1);
        context.Equal(string.Empty, CompressionUtils.Decompress(empty, 1),
            "valid empty message");
    }

    private static void StrictUtf8Decoding(TestContext context)
    {
        byte[][] invalidSequences =
        {
            new byte[] { 0x80 },
            new byte[] { 0xC0, 0xAF },
            new byte[] { 0xC3, 0x28 },
            new byte[] { 0xED, 0xA0, 0x80 },
            new byte[] { 0xF4, 0x90, 0x80, 0x80 },
            new byte[] { 0xE2, 0x82 },
        };

        foreach (byte[] invalid in invalidSequences)
        {
            byte[] compressed = CompressRaw(invalid);
            context.Throws<InvalidDataException>(
                () => CompressionUtils.Decompress(compressed, 64),
                $"invalid UTF-8 {Convert.ToHexString(invalid)}");
        }
    }

    private static void MalformedGzipRejection(TestContext context)
    {
        context.Throws<InvalidDataException>(
            () => CompressionUtils.Decompress(Array.Empty<byte>(), 64), "empty gzip input");
        context.Throws<InvalidDataException>(
            () => CompressionUtils.Decompress(new byte[] { 1, 2, 3, 4 }, 64),
            "invalid gzip header");

        byte[] valid = CompressionUtils.Compress("integrity-check");
        byte[] corrupt = (byte[])valid.Clone();
        corrupt[corrupt.Length - 8] ^= 0x40;
        context.Throws<InvalidDataException>(
            () => CompressionUtils.Decompress(corrupt, 64), "corrupt gzip checksum");

        for (int retainedLength = 1; retainedLength < valid.Length; retainedLength++)
        {
            byte[] truncated = valid.Take(retainedLength).ToArray();
            context.Throws<InvalidDataException>(
                () => CompressionUtils.Decompress(truncated, 64),
                $"gzip truncated to {retainedLength} bytes");
        }

        byte[] trailing = valid.Concat(new byte[] { 0xAA, 0xBB, 0xCC }).ToArray();
        context.Throws<InvalidDataException>(
            () => CompressionUtils.Decompress(trailing, 64), "gzip trailing garbage");
        byte[] concatenated = valid.Concat(CompressionUtils.Compress("second-member")).ToArray();
        context.Throws<InvalidDataException>(
            () => CompressionUtils.Decompress(concatenated, 64), "multiple gzip members");
    }

    private static void SeededCompressionFuzz(TestContext context)
    {
        for (int iteration = 0; iteration < 300; iteration++)
        {
            int scalarCount = context.Random.Next(0, 257);
            var text = new StringBuilder();
            for (int index = 0; index < scalarCount; index++)
            {
                int scalar;
                do
                {
                    scalar = context.Random.Next(0x110000);
                }
                while (scalar is >= 0xD800 and <= 0xDFFF);
                text.Append(char.ConvertFromUtf32(scalar));
            }

            string value = text.ToString();
            int byteCount = Encoding.UTF8.GetByteCount(value);
            int limit = Math.Max(1, byteCount);
            byte[] compressed = CompressionUtils.Compress(value, limit);
            context.Equal(value, CompressionUtils.Decompress(compressed, limit),
                $"fuzz iteration {iteration}");
        }
    }

    private static void CompressionBombLimit(TestContext context)
    {
        const int limit = 64 * 1024;
        string expanded = new string('z', 1024 * 1024);
        byte[] compressed = CompressionUtils.Compress(expanded);
        // The bomb only exists if the compressed form slips under the limit that
        // the expanded form must violate. Anchoring the fixture to that limit
        // keeps the test meaningful at any compression level.
        context.True(compressed.Length < limit,
            "fixture must compress below the decompression limit it is testing");
        context.True(expanded.Length > limit, "fixture must expand past the limit");
        context.Throws<InvalidDataException>(
            () => CompressionUtils.Decompress(compressed, limit),
            "high-ratio payload must obey expanded-size limit");
    }

    private static void QueueFifoAndCount(TestContext context)
    {
        var queue = new ConcurrentQueueWithWait<int>();
        context.Equal(0, queue.Count, "initial count");
        context.False(queue.TryDequeue(out _), "empty nonblocking dequeue");

        for (int value = 0; value < 1000; value++)
            queue.Enqueue(value);
        context.Equal(1000, queue.Count, "count after enqueue");

        for (int expected = 0; expected < 500; expected++)
        {
            context.True(queue.TryDequeue(out int actual), "nonblocking dequeue succeeds");
            context.Equal(expected, actual, "FIFO nonblocking order");
        }
        for (int expected = 500; expected < 1000; expected++)
        {
            context.True(queue.WaitAndTryDequeue(out int actual), "blocking dequeue succeeds");
            context.Equal(expected, actual, "FIFO blocking order");
        }

        context.Equal(0, queue.Count, "final count");
        context.False(queue.TryDequeue(out _), "final empty dequeue");
    }

    private static async Task QueueCancellationPreservesItems(TestContext context)
    {
        var queue = new ConcurrentQueueWithWait<int>();
        using var cancellation = new CancellationTokenSource();
        using var entered = new ManualResetEventSlim(false);

        Task<bool> waiter = Task.Run(() =>
        {
            entered.Set();
            try
            {
                queue.WaitAndTryDequeue(out _, cancellation.Token);
                return false;
            }
            catch (OperationCanceledException)
            {
                return true;
            }
        });

        context.True(entered.Wait(TimeSpan.FromSeconds(2)), "waiter entered dequeue");
        cancellation.Cancel();
        context.True(await waiter.WaitAsync(context.CancellationToken).ConfigureAwait(false),
            "blocked waiter observed cancellation");

        queue.Enqueue(42);
        context.True(queue.TryDequeue(out int item), "item survives prior cancellation");
        context.Equal(42, item, "post-cancellation item");
        context.Equal(0, queue.Count, "post-cancellation count");
    }

    private static async Task QueueWakesEveryWaiter(TestContext context)
    {
        const int waiterCount = 32;
        var queue = new ConcurrentQueueWithWait<int>();
        using var start = new ManualResetEventSlim(false);
        int entered = 0;

        Task<int>[] waiters = Enumerable.Range(0, waiterCount).Select(_ =>
            Task.Factory.StartNew(() =>
            {
                Interlocked.Increment(ref entered);
                start.Wait(context.CancellationToken);
                queue.WaitAndTryDequeue(out int item, context.CancellationToken);
                return item;
            }, CancellationToken.None, TaskCreationOptions.LongRunning,
                TaskScheduler.Default)).ToArray();

        context.Eventually(() => Volatile.Read(ref entered) == waiterCount,
            "all queue waiters started");
        start.Set();
        for (int value = 0; value < waiterCount; value++)
            queue.Enqueue(value);

        int[] results = await Task.WhenAll(waiters).WaitAsync(context.CancellationToken)
            .ConfigureAwait(false);
        context.SequenceEqual(Enumerable.Range(0, waiterCount), results.OrderBy(value => value),
            "each published item consumed exactly once");
        context.Equal(0, queue.Count, "queue drained by waiters");
    }

    private static async Task QueueMultiProducerConsumer(TestContext context)
    {
        const int producerCount = 4;
        const int consumerCount = 4;
        const int itemsPerProducer = 2500;
        const int total = producerCount * itemsPerProducer;
        var queue = new ConcurrentQueueWithWait<int>();
        var consumed = new ConcurrentDictionary<int, byte>();
        int duplicates = 0;

        Task[] consumers = Enumerable.Range(0, consumerCount).Select(_ =>
            Task.Factory.StartNew(() =>
            {
                for (int index = 0; index < total / consumerCount; index++)
                {
                    queue.WaitAndTryDequeue(out int item, context.CancellationToken);
                    if (!consumed.TryAdd(item, 0))
                        Interlocked.Increment(ref duplicates);
                }
            }, CancellationToken.None, TaskCreationOptions.LongRunning,
                TaskScheduler.Default)).ToArray();

        Task[] producers = Enumerable.Range(0, producerCount).Select(producer => Task.Run(() =>
        {
            int start = producer * itemsPerProducer;
            for (int index = 0; index < itemsPerProducer; index++)
            {
                queue.Enqueue(start + index);
                if ((index & 63) == 0)
                    Thread.Yield();
            }
        })).ToArray();

        await Task.WhenAll(producers.Concat(consumers)).WaitAsync(context.CancellationToken)
            .ConfigureAwait(false);
        context.Equal(0, Volatile.Read(ref duplicates), "duplicate queue deliveries");
        context.Equal(total, consumed.Count, "unique queue deliveries");
        context.Equal(0, queue.Count, "queue count after concurrent drain");
        context.False(queue.TryDequeue(out _), "no phantom semaphore permit");
    }

    private static void CompleteReadArgumentContracts(TestContext context)
    {
        var socket = new FragmentedReadSocket(new byte[] { 1, 2, 3 });
        context.Throws<ArgumentOutOfRangeException>(
            () => socket.ReadComplete(-1), "negative allocated read count");
        context.Throws<ArgumentNullException>(
            () => socket.ReadComplete(null!, 0), "null destination");
        context.Throws<ArgumentOutOfRangeException>(
            () => socket.ReadComplete(new byte[3], -1), "negative destination count");
        context.Throws<ArgumentOutOfRangeException>(
            () => socket.ReadComplete(new byte[3], 4), "count beyond destination");

        var zeroSocket = new FragmentedReadSocket(new byte[] { 9 });
        context.SequenceEqual(Array.Empty<byte>(), zeroSocket.ReadComplete(0),
            "zero allocated read");
        zeroSocket.ReadComplete(new byte[4], 0);
        context.Equal(0, zeroSocket.ReadCalls, "zero read never calls transport");

        var partialSocket = new FragmentedReadSocket(new byte[] { 4, 5, 6 }, maxReadSize: 1);
        byte[] destination = Enumerable.Repeat((byte)0xCC, 8).ToArray();
        partialSocket.ReadComplete(destination, 3);
        context.SequenceEqual(new byte[] { 4, 5, 6 }, destination.Take(3),
            "requested destination prefix");
        context.True(destination.Skip(3).All(value => value == 0xCC),
            "read does not alter destination suffix");
    }

    private static void CompleteReadEofBoundaries(TestContext context)
    {
        const int requested = 32;
        byte[] full = Enumerable.Range(0, requested).Select(value => (byte)value).ToArray();
        for (int available = 0; available < requested; available++)
        {
            var socket = new FragmentedReadSocket(full.Take(available).ToArray(), maxReadSize: 3);
            context.Throws<IOException>(
                () => socket.ReadComplete(requested),
                $"EOF after {available} of {requested} bytes");
        }

        var exact = new FragmentedReadSocket(full, maxReadSize: 1);
        context.SequenceEqual(full, exact.ReadComplete(requested), "one-byte fragmented read");
    }

    private static void CompleteReadRejectsInvalidCounts(TestContext context)
    {
        foreach (int invalid in new[] { -1, int.MinValue, 2, int.MaxValue })
        {
            var socket = new InvalidCountSocket(invalid);
            IOException error = context.Throws<IOException>(
                () => socket.ReadComplete(1), $"transport returned {invalid}");
            context.True(error.Message.Contains("invalid read count", StringComparison.OrdinalIgnoreCase),
                "invalid transport count is diagnosed");
        }

        var expected = new TestReadException("injected read failure");
        var throwing = new ThrowingReadSocket(expected);
        TestReadException actual = context.Throws<TestReadException>(
            () => throwing.ReadComplete(1), "transport exception propagation");
        context.True(ReferenceEquals(expected, actual), "original transport exception preserved");
    }

    private static void SeededFragmentedReads(TestContext context)
    {
        for (int iteration = 0; iteration < 500; iteration++)
        {
            int length = context.Random.Next(0, 4097);
            byte[] expected = new byte[length];
            context.Random.NextBytes(expected);
            int maxRead = context.Random.Next(1, 130);
            var socket = new FragmentedReadSocket(expected, maxRead);
            byte[] actual = socket.ReadComplete(length);
            context.SequenceEqual(expected, actual, $"fragmented read iteration {iteration}");
            context.True(socket.ReadCalls <= length + 1,
                $"bounded read calls in iteration {iteration}");
        }
    }

    private static byte[] CompressRaw(byte[] bytes)
    {
        using var output = new MemoryStream();
        using (var gzip = new GZipStream(output, CompressionLevel.Optimal, leaveOpen: true))
            gzip.Write(bytes, 0, bytes.Length);
        return output.ToArray();
    }

    private class StubSocket : ISocketStream
    {
        public bool Connected => true;
        public string? Name => "core-primitive-test";
        public int MaxChunkSize => 1024;
        public int MaxBytesPerSecond => int.MaxValue;
        public virtual int Read(byte[] buffer, int offset, int count) => 0;
        public void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public void Close() { }
        public Task ConnectAsync() => Task.CompletedTask;

        // Default interface members are callable through the interface type but
        // are not inherited as concrete class members. These wrappers keep the
        // tests readable while still exercising the production implementations.
        public byte[] ReadComplete(int count) =>
            ((ISocketStream)this).ReadUntilComplete(count);
        public void ReadComplete(byte[] buffer, int count) =>
            ((ISocketStream)this).ReadUntilComplete(buffer, count);
    }

    private sealed class FragmentedReadSocket : StubSocket
    {
        private readonly byte[] bytes;
        private readonly int maxReadSize;
        private int position;

        public FragmentedReadSocket(byte[] bytes, int maxReadSize = int.MaxValue)
        {
            this.bytes = bytes;
            this.maxReadSize = maxReadSize;
        }

        public int ReadCalls { get; private set; }

        public override int Read(byte[] buffer, int offset, int count)
        {
            ReadCalls++;
            if (position == bytes.Length)
                return 0;
            int length = Math.Min(Math.Min(count, maxReadSize), bytes.Length - position);
            Array.Copy(bytes, position, buffer, offset, length);
            position += length;
            return length;
        }
    }

    private sealed class InvalidCountSocket : StubSocket
    {
        private readonly int result;
        public InvalidCountSocket(int result) => this.result = result;
        public override int Read(byte[] buffer, int offset, int count) => result;
    }

    private sealed class ThrowingReadSocket : StubSocket
    {
        private readonly Exception exception;
        public ThrowingReadSocket(Exception exception) => this.exception = exception;
        public override int Read(byte[] buffer, int offset, int count) => throw exception;
    }

    private sealed class TestReadException : IOException
    {
        public TestReadException(string message) : base(message) { }
    }
}
