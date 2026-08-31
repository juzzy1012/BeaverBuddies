using System.Net;
using System.Net.Sockets;
using Newtonsoft.Json.Linq;
using TimberNet;

internal static class WireCompatibilityHandshakeTests
{
    private static readonly string BuildA =
        ProtocolCompatibility.ComputeBuildFingerprint(
            "BeaverBuddies:mvid-a", "TimberNet:mvid-a", "game:1.0.8", "trace:bounded");
    private static readonly string BuildB =
        ProtocolCompatibility.ComputeBuildFingerprint(
            "BeaverBuddies:mvid-b", "TimberNet:mvid-a", "game:1.0.8", "trace:bounded");

    public static IEnumerable<TestCase> Cases()
    {
        yield return TestCase.Sync("compatibility", "fingerprint framing is unambiguous",
            FingerprintFramingIsUnambiguous);
        yield return TestCase.Sync("compatibility", "hello schema rejects malformed peers",
            HelloSchemaRejectsMalformedPeers);
        yield return TestCase.Sync("compatibility", "matching build handshakes before map",
            MatchingBuildHandshakesBeforeMap);
        yield return TestCase.Sync("compatibility", "build mismatch is rejected before map",
            BuildMismatchRejectedBeforeMap);
        yield return TestCase.Sync("compatibility", "legacy map-first host is rejected",
            LegacyMapFirstHostIsRejected);
        yield return TestCase.Sync("compatibility", "malformed peer receives terminal rejection",
            MalformedPeerReceivesTerminalRejection);
        yield return TestCase.Sync("compatibility", "silent peer has bounded handshake deadline",
            SilentPeerHasBoundedDeadline);
    }

    private static void FingerprintFramingIsUnambiguous(TestContext context)
    {
        string first = ProtocolCompatibility.ComputeBuildFingerprint("ab", "c");
        string second = ProtocolCompatibility.ComputeBuildFingerprint("a", "bc");
        context.NotEqual(first, second, "length framing must distinguish concatenation");
        context.Equal(first, ProtocolCompatibility.ComputeBuildFingerprint("ab", "c"),
            "fingerprint must be deterministic");
        context.Equal(64, first.Length, "SHA-256 hex length");
        context.Throws<ArgumentException>(
            () => ProtocolCompatibility.ComputeBuildFingerprint());
        context.Throws<ArgumentException>(
            () => ProtocolCompatibility.ComputeBuildFingerprint("ok", null!));
        context.True(ProtocolCompatibility.IsCompatibilityFailure(
                ProtocolCompatibility.FailurePrefix + " details"),
            "compatibility failures must be machine-classifiable");
        context.False(ProtocolCompatibility.IsCompatibilityFailure(
                "ordinary transport failure"),
            "transport failures must remain retryable");
    }

    private static void HelloSchemaRejectsMalformedPeers(TestContext context)
    {
        JObject valid = ProtocolCompatibility.CreateClientHello(BuildA);
        ProtocolCompatibility.ValidateClientHello(valid, BuildA);

        var malformed = new List<JObject>
        {
            new JObject(),
            new JObject(valid) { ["extra"] = true },
            new JObject(valid) { [ProtocolCompatibility.KindKey] =
                ProtocolCompatibility.ServerHelloKind },
            new JObject(valid) { [ProtocolCompatibility.ProtocolKey] = "2" },
            new JObject(valid) { [ProtocolCompatibility.ProtocolKey] =
                ProtocolCompatibility.ProtocolVersion + 1 },
            new JObject(valid) { [ProtocolCompatibility.FingerprintKey] = "short" },
            new JObject(valid) { [ProtocolCompatibility.FingerprintKey] =
                new string('z', ProtocolCompatibility.FingerprintLength) },
        };

        foreach (JObject hello in malformed)
            context.Throws<InvalidDataException>(
                () => ProtocolCompatibility.ValidateClientHello(hello, BuildA));

        InvalidDataException mismatch = context.Throws<InvalidDataException>(
            () => ProtocolCompatibility.ValidateClientHello(valid, BuildB));
        context.True(mismatch.Message.Contains("exact same mod package",
            StringComparison.OrdinalIgnoreCase), "mismatch must explain remediation");
        context.True(mismatch.Message.Contains(
            ProtocolCompatibility.DescribeFingerprint(BuildA), StringComparison.Ordinal),
            "mismatch must identify remote build");
        context.True(mismatch.Message.Contains(
            ProtocolCompatibility.DescribeFingerprint(BuildB), StringComparison.Ordinal),
            "mismatch must identify local build");
    }

    private static void MatchingBuildHandshakesBeforeMap(TestContext context)
    {
        int port = FindPort();
        byte[] expectedMap = { 7, 1, 7, 3 };
        using var server = NewServer(port, expectedMap, BuildA);
        server.Start();

        using var socket = new TcpClient();
        socket.Connect(IPAddress.Loopback, port);
        NetworkStream stream = socket.GetStream();
        stream.ReadTimeout = 3000;
        WriteFrame(stream, ProtocolCompatibility.Encode(
            ProtocolCompatibility.CreateClientHello(BuildA)));

        byte[] first = ReadFrame(stream);
        JObject hello = ProtocolCompatibility.Decode(first);
        ProtocolCompatibility.ValidateServerHello(hello, BuildA);
        context.SequenceEqual(expectedMap, ReadFrame(stream),
            "map must follow the accepted server hello");
    }

    private static void BuildMismatchRejectedBeforeMap(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 1, 2, 3 }, BuildA);
        using var client = new TimberClient(
            new TCPClientWrapper("127.0.0.1", port),
            TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1),
            TimeSpan.FromSeconds(1), BuildB);
        string? error = null;
        bool mapReceived = false;
        client.OnError += message => error = message;
        client.OnMapReceived += _ => mapReceived = true;
        server.Start();
        client.Start();

        context.Eventually(() => Volatile.Read(ref error) != null,
            "mismatched client did not receive a terminal error", client.Update);
        context.False(mapReceived, "mismatched client must not receive map bytes");
        context.True(error!.Contains("Incompatible BeaverBuddies build",
            StringComparison.Ordinal), "mismatch error must be explicit");
        context.True(error.Contains("exact same mod package",
            StringComparison.OrdinalIgnoreCase), "mismatch error must be actionable");
        context.Eventually(() => server.ClientCount == 0,
            "mismatched peer was registered in the session", server.Update);
    }

    private static void MalformedPeerReceivesTerminalRejection(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 9 }, BuildA);
        server.Start();
        using var socket = new TcpClient();
        socket.Connect(IPAddress.Loopback, port);
        NetworkStream stream = socket.GetStream();
        stream.ReadTimeout = 3000;
        WriteFrame(stream, CompressionUtils.Compress("{}"));

        context.Equal(0, ReadFrame(stream).Length, "terminal rejection sentinel");
        string error = CompressionUtils.Decompress(ReadFrame(stream),
            TimberNetBase.MAX_ERROR_SIZE);
        context.True(error.Contains("compatibility handshake failed",
            StringComparison.OrdinalIgnoreCase), "malformed rejection must be clear");
        context.Equal(0, server.ClientCount, "malformed peer must never be registered");
    }

    private static void LegacyMapFirstHostIsRejected(TestContext context)
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        Task legacyHost = Task.Run(() =>
        {
            using TcpClient accepted = listener.AcceptTcpClient();
            NetworkStream stream = accepted.GetStream();
            stream.ReadTimeout = 3000;
            _ = ReadFrame(stream); // Ignore the new client's hello.
            WriteFrame(stream, new byte[] { 0x50, 0x4B, 0x03, 0x04, 1, 2, 3 });
        });

        try
        {
            using var client = new TimberClient(
                new TCPClientWrapper("127.0.0.1", port),
                TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(1), BuildA);
            string? error = null;
            bool mapReceived = false;
            client.OnError += message => error = message;
            client.OnMapReceived += _ => mapReceived = true;
            client.Start();

            context.Eventually(() => Volatile.Read(ref error) != null,
                "legacy map-first host was not rejected", client.Update);
            context.False(mapReceived,
                "legacy payload must never reach the map callback");
            context.True(ProtocolCompatibility.IsCompatibilityFailure(error),
                "legacy host rejection must be classified as compatibility failure");
            legacyHost.Wait(context.CancellationToken);
        }
        finally
        {
            listener.Stop();
        }
    }

    private static void SilentPeerHasBoundedDeadline(TestContext context)
    {
        int port = FindPort();
        using var server = new TimberServer(
            new TCPListenerWrapper(port),
            () => Task.FromResult(new byte[] { 4 }), null,
            handshakeTimeout: TimeSpan.FromMilliseconds(75),
            buildFingerprint: BuildA);
        server.Start();
        using var socket = new TcpClient();
        socket.Connect(IPAddress.Loopback, port);
        NetworkStream stream = socket.GetStream();
        stream.ReadTimeout = 2000;
        context.Eventually(() => IsClosed(stream),
            "silent peer remained connected beyond handshake deadline",
            timeout: TimeSpan.FromSeconds(2));
        context.Equal(0, server.ClientCount, "silent peer must never be registered");
    }

    private static bool IsClosed(NetworkStream stream)
    {
        try
        {
            return stream.ReadByte() == -1;
        }
        catch (IOException)
        {
            return true;
        }
        catch (ObjectDisposedException)
        {
            return true;
        }
    }

    private static TimberServer NewServer(int port, byte[] map, string fingerprint) =>
        new TimberServer(new TCPListenerWrapper(port), () => Task.FromResult(map), null,
            frameReadTimeout: TimeSpan.FromSeconds(1),
            handshakeTimeout: TimeSpan.FromSeconds(1),
            buildFingerprint: fingerprint);

    private static int FindPort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static void WriteFrame(Stream stream, byte[] payload)
    {
        byte[] header = BitConverter.GetBytes(payload.Length);
        if (BitConverter.IsLittleEndian)
            Array.Reverse(header);
        stream.Write(header, 0, header.Length);
        stream.Write(payload, 0, payload.Length);
    }

    private static byte[] ReadFrame(Stream stream)
    {
        byte[] header = ReadExactly(stream, TimberNetBase.HEADER_SIZE);
        if (BitConverter.IsLittleEndian)
            Array.Reverse(header);
        int length = BitConverter.ToInt32(header, 0);
        if (length < 0 || length > TimberNetBase.MAX_MAP_SIZE)
            throw new InvalidDataException($"Invalid test frame length {length}.");
        return ReadExactly(stream, length);
    }

    private static byte[] ReadExactly(Stream stream, int length)
    {
        byte[] bytes = new byte[length];
        int offset = 0;
        while (offset < length)
        {
            int read = stream.Read(bytes, offset, length - offset);
            if (read == 0)
                throw new EndOfStreamException();
            offset += read;
        }
        return bytes;
    }
}
