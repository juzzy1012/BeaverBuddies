using System.Collections.Concurrent;
using System.Diagnostics;
using System.IO.Compression;
using System.Net;
using System.Net.Sockets;
using Newtonsoft.Json.Linq;
using TimberNet;

internal static class ProtocolSafetyTests
{
    public static IEnumerable<TestCase> Cases()
    {
        foreach (TestCase test in WireCompatibilityHandshakeTests.Cases())
            yield return test;
        yield return TestCase.Sync("protocol", "lifecycle transitions are one shot", LifecycleTransitions);
        yield return TestCase.Sync("protocol", "event envelope schema is strict", StrictEventEnvelope);
        yield return TestCase.Sync("protocol", "event ordering is stable", StableEventOrdering);
        yield return TestCase.Sync("protocol", "invalid transfer settings write nothing", InvalidTransferSettingsWriteNothing);
        yield return TestCase.Sync("protocol", "invalid outgoing event fails closed", InvalidOutgoingEventFailsClosed);
        yield return TestCase.Sync("client", "ready waits for explicit sync complete", ReadyWaitsForSyncComplete);
        yield return TestCase.Sync("client", "sync before state is fatal", SyncBeforeStateIsFatal);
        yield return TestCase.Sync("client", "duplicate state is fatal", DuplicateStateIsFatal);
        yield return TestCase.Sync("client", "malformed authoritative JSON is fatal", MalformedJsonIsFatal);
        yield return TestCase.Sync("client", "missing event type is fatal", MissingTypeIsFatal);
        yield return TestCase.Sync("client", "missing event tick is fatal", MissingTickIsFatal);
        yield return TestCase.Sync("client", "terminal error is not a disconnect", TerminalErrorIsNotDisconnect);
        yield return TestCase.Sync("client", "initial response has a deadline", InitialResponseDeadline);
        yield return TestCase.Sync("client", "partial map body has a deadline", PartialMapDeadline);
        yield return TestCase.Sync("client", "observer failures are isolated", ObserverFailuresAreIsolated);
        yield return TestCase.Sync("client", "receive backlog is bounded", ReceiveBacklogIsBounded);
        yield return TestCase.Sync("server", "checkpoint contributes to epoch hash", CheckpointContributesToHash);
        yield return TestCase.Sync("server", "setup order ends with sync marker", SetupOrderEndsWithMarker);
        yield return TestCase.Sync("server", "ready token is bound to source", ReadyTokenBoundToSource);
        yield return TestCase.Sync("server", "pre-ready gameplay is rejected", PreReadyGameplayRejected);
        yield return TestCase.Sync("server", "duplicate ready is idempotent", DuplicateReadyIsIdempotent);
        yield return TestCase.Sync("server", "maximum client count is enforced", MaximumClientCountEnforced);
        yield return TestCase.Sync("server", "unready peer is timed out", UnreadyPeerTimesOut);
        yield return TestCase.Sync("server", "manual start waits for unready peers", ManualStartWaitsForUnreadyPeer);
        yield return TestCase.Sync("server", "sealed barrier survives peer disconnect", SealedBarrierSurvivesDisconnect);
        yield return TestCase.Sync("server", "reconnect evicts stale peer", ReconnectEvictsStalePeer);
        yield return TestCase.Sync("server", "unidentified peers are never evicted", UnidentifiedPeersAreNeverEvicted);
        yield return TestCase.Sync("server", "silent peer hits idle deadline", SilentPeerHitsIdleDeadline);
        yield return TestCase.Sync("server", "keepalives hold idle connection open", KeepAlivesHoldIdleConnectionOpen);
        yield return TestCase.Sync("server", "keepalives do not affect hash or events", KeepAlivesDoNotAffectHashOrEvents);
        yield return TestCase.Sync("server", "ready tokens avoid game randomness", ReadyTokensAvoidGameRandomness);
        yield return TestCase.Sync("server", "slow setup peer does not block healthy peer", SlowPeerDoesNotBlockHealthyPeer);
        yield return TestCase.Sync("server", "slow peer backlog is bounded", SlowPeerBacklogIsBounded);
        yield return TestCase.Sync("server", "authorized payload is immutable snapshot", AuthorizedPayloadIsSnapshot);
        yield return TestCase.Sync("server", "concurrent authority preserves client hashes", ConcurrentAuthorityPreservesHashes);
        yield return TestCase.Sync("server", "close cancels clients awaiting checkpoint", CloseCancelsAwaitingCheckpoint);
        yield return TestCase.Sync("fuzz", "random invalid frame headers fail closed", RandomInvalidHeadersFailClosed);
    }

    private static void LifecycleTransitions(TestContext context)
    {
        var net = new ExposedNet();
        context.False(net.Started, "new session must not be started");
        net.Start();
        context.True(net.Started, "Start must publish started state");
        context.Throws<InvalidOperationException>(net.Start, "double start");
        net.Close();
        net.Close();
        context.True(net.IsStopped, "Close must be idempotent");

        var closed = new ExposedNet();
        closed.Close();
        context.Throws<ObjectDisposedException>(closed.Start, "start after close");
    }

    private static void StrictEventEnvelope(TestContext context)
    {
        context.Equal(0, TimberNetBase.GetTick(Event(0, "Valid")));
        context.Equal(int.MaxValue, TimberNetBase.GetTick(Event(int.MaxValue, "Valid")));
        context.Equal("Valid", TimberNetBase.GetType(Event(0, "Valid")));

        foreach (JToken invalid in new JToken[]
        {
            JValue.CreateNull(), new JValue(true), new JValue(1.25), new JValue("4"),
            new JValue(-1L), new JValue((long)int.MaxValue + 1),
        })
        {
            var message = new JObject { [TimberNetBase.TYPE_KEY] = "T",
                [TimberNetBase.TICKS_KEY] = invalid };
            context.Throws<InvalidDataException>(() => TimberNetBase.GetTick(message));
        }

        foreach (JToken invalid in new JToken[]
        {
            JValue.CreateNull(), new JValue(1), new JValue(true), new JValue(""),
            new JValue("   "), new JValue(new string('x', 257)),
        })
        {
            var message = new JObject { [TimberNetBase.TYPE_KEY] = invalid,
                [TimberNetBase.TICKS_KEY] = 0 };
            context.Throws<InvalidDataException>(() => TimberNetBase.GetType(message));
        }
    }

    private static void StableEventOrdering(TestContext context)
    {
        var net = new ExposedNet();
        foreach (int tick in new[] { 5, 1, 3, 3, 0, 5, 2 })
            net.Insert(Event(tick, $"E{tick}"));
        context.SequenceEqual(new[] { 0, 1, 2, 3, 3, 5, 5 }, net.PendingTicks);

        var values = new List<(int Tick, int Id)>
        {
            (0, 1), (1, 2), (1, 3), (2, 4),
        };
        List<(int Tick, int Id)> popped = TimberNetBase.PopEventsForTick(
            1, values, value => value.Tick);
        context.SequenceEqual(new[] { 1, 2, 3 }, popped.Select(value => value.Id));
        context.SequenceEqual(new[] { 4 }, values.Select(value => value.Id));
    }

    private static void InvalidTransferSettingsWriteNothing(TestContext context)
    {
        var net = new ExposedNet();
        foreach ((int chunk, int rate) in new[] { (0, 1), (-1, 1), (1, 0), (1, -1) })
        {
            var socket = new MemorySocket(chunk, rate);
            context.Throws<InvalidOperationException>(() => net.SendFrame(socket, new byte[] { 1 }));
            context.Equal(0, socket.Written.Length,
                $"invalid limits {chunk}/{rate} must not leak a header");
            socket.Close();
        }
    }

    private static void InvalidOutgoingEventFailsClosed(TestContext context)
    {
        var net = new ExposedNet();
        var socket = new MemorySocket();
        context.False(net.SendMessage(socket, new JObject { [TimberNetBase.TICKS_KEY] = 0 }),
            "invalid message should not send");
        context.False(socket.Connected, "invalid outgoing event must close its peer");
        context.Equal(0, socket.Written.Length, "invalid event must write zero bytes");
    }

    private static void ReadyWaitsForSyncComplete(TestContext context)
    {
        using var socket = new MemorySocket();
        using var client = NewFastClient(socket);
        socket.Feed(Frame(new byte[] { 1, 2, 3 }));
        socket.Feed(EventFrame(State("token-a", 123)));
        client.Start();
        context.Eventually(() => socket.PendingInputBytes == 0,
            "client did not consume state", client.Update);
        client.NotifyLoaded();
        client.Update();
        context.Equal(1, CompleteFrames(socket.Written).Count,
            "only the compatibility hello may be sent before SyncComplete");

        socket.Feed(EventFrame(Event(0, TimberNetBase.SYNC_COMPLETE_EVENT)));
        context.Eventually(() => CompleteFrames(socket.Written).Count == 2,
            "client did not send ready after SyncComplete", client.Update);
        JObject ready = DecodeEvent(CompleteFrames(socket.Written)[1]);
        context.Equal(TimberNetBase.CLIENT_READY_EVENT, TimberNetBase.GetType(ready));
        context.Equal("token-a", ready[TimberNetBase.READY_TOKEN_KEY]!.Value<string>());
    }

    private static void SyncBeforeStateIsFatal(TestContext context)
    {
        AssertFatalClientFrames(context,
            EventFrame(Event(0, TimberNetBase.SYNC_COMPLETE_EVENT)));
    }

    private static void DuplicateStateIsFatal(TestContext context)
    {
        AssertFatalClientFrames(context,
            EventFrame(State("one", 1)), EventFrame(State("two", 1)));
    }

    private static void MalformedJsonIsFatal(TestContext context)
    {
        AssertFatalClientFrames(context, Frame(CompressionUtils.Compress("{")));
    }

    private static void MissingTypeIsFatal(TestContext context)
    {
        AssertFatalClientFrames(context,
            EventFrame(new JObject { [TimberNetBase.TICKS_KEY] = 0 }));
    }

    private static void MissingTickIsFatal(TestContext context)
    {
        AssertFatalClientFrames(context,
            EventFrame(new JObject { [TimberNetBase.TYPE_KEY] = "NoTick" }));
    }

    private static void AssertFatalClientFrames(TestContext context, params byte[][] eventFrames)
    {
        using var socket = new MemorySocket();
        using var client = NewFastClient(socket);
        int disconnects = 0;
        client.OnDisconnected += _ => Interlocked.Increment(ref disconnects);
        socket.Feed(Frame(new byte[] { 9 }));
        foreach (byte[] frame in eventFrames)
            socket.Feed(frame);
        client.Start();
        context.Eventually(() => Volatile.Read(ref disconnects) == 1,
            "invalid authoritative data did not terminate the connection", client.Update);
        client.Update();
        context.False(socket.Connected, "invalid authoritative data must close the source");
        context.Equal(1, Volatile.Read(ref disconnects), "disconnect notification count");
    }

    private static void TerminalErrorIsNotDisconnect(TestContext context)
    {
        using var socket = new MemorySocket();
        using var client = NewFastClient(socket);
        string? error = null;
        int disconnects = 0;
        client.OnError += value => error = value;
        client.OnDisconnected += _ => disconnects++;
        socket.Feed(Header(0));
        socket.Feed(Frame(CompressionUtils.Compress("retry later")));
        client.Start();
        context.Eventually(() => Volatile.Read(ref error) != null,
            "terminal error was not delivered", client.Update);
        context.Equal("retry later", error);
        context.Equal(0, disconnects, "terminal response must not also report disconnect");
        context.False(socket.Connected, "terminal response must close locally");
    }

    private static void InitialResponseDeadline(TestContext context)
    {
        using var socket = new MemorySocket();
        using var client = new TimberClient(socket,
            TimeSpan.FromSeconds(1), TimeSpan.FromMilliseconds(40),
            TimeSpan.FromSeconds(1));
        string? error = null;
        client.OnError += value => error = value;
        client.Start();
        context.Eventually(() => Volatile.Read(ref error) != null,
            "silent host did not hit response deadline", client.Update, TimeSpan.FromSeconds(2));
        context.Eventually(() => !socket.Connected,
            "response timeout must close socket", timeout: TimeSpan.FromSeconds(1));
    }

    private static void PartialMapDeadline(TestContext context)
    {
        using var socket = new MemorySocket();
        using var client = new TimberClient(socket,
            TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1),
            TimeSpan.FromMilliseconds(40));
        int disconnects = 0;
        client.OnDisconnected += _ => Interlocked.Increment(ref disconnects);
        socket.Feed(ServerHelloFrame());
        socket.Feed(Header(20));
        socket.Feed(new byte[] { 1, 2, 3 });
        client.Start();
        context.Eventually(() => Volatile.Read(ref disconnects) == 1,
            "partial map body did not time out", client.Update, TimeSpan.FromSeconds(2));
        context.False(socket.Connected, "map timeout must close socket");
    }

    private static void ObserverFailuresAreIsolated(TestContext context)
    {
        using var socket = new MemorySocket();
        using var client = NewFastClient(socket);
        client.OnLog += _ => throw new Exception("log observer");
        client.OnMapTransferStarted += _ => throw new Exception("progress observer");
        client.OnMapReceived += _ => throw new Exception("map observer");
        client.OnDisconnected += _ => throw new Exception("disconnect observer");
        client.OnError += _ => throw new Exception("error observer");
        socket.Feed(Frame(new byte[] { 1 }));
        socket.CompleteInput();
        client.Start();
        context.Eventually(() => !socket.Connected, "client reader did not finish", client.Update);
        client.Update();
    }

    private static void ReceiveBacklogIsBounded(TestContext context)
    {
        using var socket = new MemorySocket();
        using var client = NewFastClient(socket);
        socket.Feed(Frame(new byte[] { 1 }));
        byte[] eventFrame = EventFrame(Event(0, "Flood"));
        for (int index = 0; index <= TimberNetBase.MAX_PENDING_RECEIVED_EVENTS; index++)
            socket.Feed(eventFrame);
        client.Start();
        context.Eventually(() => !socket.Connected,
            "receive flood did not hit bounded queue", timeout: TimeSpan.FromSeconds(5));
    }

    private static void CheckpointContributesToHash(TestContext context)
    {
        int port = FindPort();
        byte[] map = Enumerable.Range(0, 256).Select(value => (byte)value).ToArray();
        using var server = NewServer(port, map, minimumReady: 1, initialization: true);
        server.Start();
        using var client = ConnectClient(port);
        WaitForMap(context, client);
        client.NotifyLoaded();
        context.Eventually(() => server.AreAllClientsReady,
            "client did not become ready", () => { client.Update(); server.Update(); });
        _ = client.ReadEvents(0);
        context.Equal(server.Hash, client.Hash, "checkpoint epoch hash");
        context.NotEqual(17, server.Hash, "checkpoint and init must affect hash");
    }

    private static void SetupOrderEndsWithMarker(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 3, 1, 4 }, initialization: true);
        server.Start();
        using RawPeer peer = ConnectRaw(port, hasInitialization: true);
        context.Equal(TimberNetBase.SET_STATE_EVENT, TimberNetBase.GetType(peer.State));
        context.Equal("Init", TimberNetBase.GetType(peer.Initialization!));
        context.Equal(TimberNetBase.SYNC_COMPLETE_EVENT, TimberNetBase.GetType(peer.SyncComplete));
        context.NotEqual(17, peer.State["hash"]!.Value<int>(),
            "state hash must already include checkpoint bytes");
    }

    private static void ReadyTokenBoundToSource(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 1, 2 }, minimumReady: 2);
        server.Start();
        using RawPeer first = ConnectRaw(port);
        using RawPeer second = ConnectRaw(port);
        first.Send(Ready(second.Token));
        context.Eventually(() => server.ClientCount == 1,
            "spoofing peer was not removed", server.Update);
        context.True(second.Client.Connected, "healthy peer was disconnected by another peer's violation");
        second.Send(Ready(second.Token));
        for (int index = 0; index < 50; index++)
            server.Update();
        context.Equal(1, server.ClientCount, "healthy peer should remain registered");
    }

    private static void PreReadyGameplayRejected(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 7 });
        server.Start();
        using RawPeer peer = ConnectRaw(port);
        peer.Send(Event(0, "Gameplay"));
        context.Eventually(() => server.ClientCount == 0,
            "pre-ready gameplay peer was not removed", server.Update);
    }

    private static void DuplicateReadyIsIdempotent(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 7 }, minimumReady: 1);
        server.Start();
        using RawPeer peer = ConnectRaw(port);
        peer.Send(Ready(peer.Token));
        peer.Send(Ready(peer.Token));
        context.Eventually(() => server.AreAllClientsReady,
            "duplicate ready did not settle", server.Update);
        context.Equal(1, server.ClientCount);
    }

    private static void MaximumClientCountEnforced(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 1 }, maximumClients: 1);
        server.Start();
        using RawPeer first = ConnectRaw(port);
        using var rejected = new TcpClient();
        rejected.Connect(IPAddress.Loopback, port);
        NetworkStream stream = rejected.GetStream();
        WriteRawFrame(stream, ProtocolCompatibility.Encode(
            ProtocolCompatibility.CreateClientHello(
                ProtocolCompatibility.LocalBuildFingerprint)));
        ProtocolCompatibility.ValidateServerHello(
            ProtocolCompatibility.Decode(ReadRawFrame(stream)),
            ProtocolCompatibility.LocalBuildFingerprint);
        byte[] sentinel = ReadRawFrame(stream);
        context.Equal(0, sentinel.Length, "rejection sentinel");
        string error = CompressionUtils.Decompress(ReadRawFrame(stream));
        context.True(error.Contains("1-client", StringComparison.Ordinal),
            "client-limit rejection should be actionable");
        context.Equal(1, server.ClientCount);
    }

    private static void UnreadyPeerTimesOut(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 1 },
            readyTimeout: TimeSpan.FromMilliseconds(50));
        server.Start();
        using RawPeer peer = ConnectRaw(port);
        context.Eventually(() => server.ClientCount == 0,
            "unready peer was not removed after deadline", server.Update,
            TimeSpan.FromSeconds(2));
    }

    private static void ManualStartWaitsForUnreadyPeer(TestContext context)
    {
        using var listener = new QueueListener();
        using var unfinished = new MemorySocket();
        unfinished.Feed(ClientHelloFrame());
        listener.Enqueue(unfinished);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1 }), null);
        server.Start();
        context.Eventually(() => server.ClientCount == 1 &&
                CompleteFrames(unfinished.Written).Count >= 4,
            "unfinished peer did not enter the lobby");
        context.False(server.AreAllClientsReady,
            "unfinished peer must hold the automatic ready barrier");

        context.False(server.TryAllowStartingWithReadyClients(),
            "manual Start Game must wait for an attached loading peer");
        context.False(server.TrySealSession(),
            "an unready peer must prevent sealing tick zero");
        context.Equal(1, server.ClientCount,
            "manual Start Game must keep the loading peer attached");
        context.True(unfinished.Connected,
            "manual Start Game must not close an in-progress map transfer");

        JObject state = DecodeEvent(CompleteFrames(unfinished.Written)[2]);
        unfinished.Feed(EventFrame(Ready(
            state[TimberNetBase.READY_TOKEN_KEY]!.Value<string>()!)));
        context.Eventually(() => server.AreAllClientsReady,
            "loading peer did not reach the ready barrier", server.Update);
        context.True(server.TrySealSession(),
            "the requested start must succeed after the peer is ready");
    }

    private static void ReadyTokensAvoidGameRandomness(TestContext context)
    {
        using var listener = new QueueListener();
        using var first = new MemorySocket();
        using var second = new MemorySocket();
        first.Feed(ClientHelloFrame());
        second.Feed(ClientHelloFrame());
        listener.Enqueue(first);
        listener.Enqueue(second);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1 }), null);
        server.Start();
        context.Eventually(() => CompleteFrames(first.Written).Count >= 4 &&
                CompleteFrames(second.Written).Count >= 4,
            "both peers did not receive setup frames");

        var tokens = new HashSet<string>(StringComparer.Ordinal)
        {
            DecodeEvent(CompleteFrames(first.Written)[2])
                [TimberNetBase.READY_TOKEN_KEY]!.Value<string>()!,
            DecodeEvent(CompleteFrames(second.Written)[2])
                [TimberNetBase.READY_TOKEN_KEY]!.Value<string>()!,
        };
        context.True(tokens.SetEquals(new[]
            {
                "0000000000000001",
                "0000000000000002",
            }), "ready tokens must be monotonic and independent of game RNG");
    }

    private static void SealedBarrierSurvivesDisconnect(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 1 }, minimumReady: 1);
        server.Start();
        using RawPeer peer = ConnectRaw(port);
        peer.Send(Ready(peer.Token));
        context.Eventually(() => server.AreAllClientsReady,
            "peer did not reach the ready barrier", server.Update);
        context.True(server.TrySealSession(), "ready cohort did not seal");

        peer.Dispose();
        context.Eventually(() => server.ClientCount == 0,
            "disconnected peer was not removed", server.Update);
        context.True(server.AreAllClientsReady,
            "a disconnect after tick-zero sealing must not freeze the host");
    }

    /// <summary>
    /// Reproduces the reconnect that used to force a manual rehost: a peer's
    /// socket goes dead without the transport noticing, so the host keeps
    /// counting it. When that peer reconnects, the stale entry must be evicted,
    /// otherwise the coordinated rehost's ready barrier is one client too high
    /// and never clears.
    /// </summary>
    private static void ReconnectEvictsStalePeer(TestContext context)
    {
        using var listener = new QueueListener();
        using var original = new MemorySocket { PeerIdentity = "steam:42" };
        original.Feed(ClientHelloFrame());
        listener.Enqueue(original);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1, 2, 3 }), null);
        server.Start();
        context.Eventually(() => server.ClientCount == 1,
            "original peer was not registered", server.Update);

        // The peer is gone but its socket still reports Connected, exactly like
        // a Steam session that collapsed without raising a failure callback.
        using var reconnect = new MemorySocket { PeerIdentity = "steam:42" };
        reconnect.Feed(ClientHelloFrame());
        listener.Enqueue(reconnect);

        // Wait on the eviction itself; ClientCount is already 1 before the
        // reconnect lands, so checking it first would pass vacuously.
        context.Eventually(() => !original.Connected,
            "reconnect did not supersede the stale peer", server.Update);
        context.Eventually(() => server.ClientCount == 1,
            "reconnect should replace the stale peer, not add to it", server.Update);
    }

    /// <summary>
    /// A transport that cannot identify its peer must never evict anyone: two
    /// unidentified connections are two different clients as far as we know.
    /// </summary>
    private static void UnidentifiedPeersAreNeverEvicted(TestContext context)
    {
        using var listener = new QueueListener();
        using var first = new MemorySocket();
        using var second = new MemorySocket();
        first.Feed(ClientHelloFrame());
        second.Feed(ClientHelloFrame());
        listener.Enqueue(first);
        listener.Enqueue(second);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1, 2, 3 }), null);
        server.Start();

        context.Eventually(() => server.ClientCount == 2,
            "both unidentified peers must stay registered", server.Update);
        context.True(first.Connected, "first peer must not be evicted");
        context.True(second.Connected, "second peer must not be evicted");
    }

    /// <summary>
    /// A peer that stops sending must be dropped. Before the idle deadline
    /// existed, the reader parked on the frame header forever and the peer stayed
    /// in the cohort indefinitely.
    /// </summary>
    private static void SilentPeerHitsIdleDeadline(TestContext context)
    {
        using var listener = new QueueListener();
        using var silent = new MemorySocket();
        silent.Feed(ClientHelloFrame());
        listener.Enqueue(silent);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1, 2, 3 }), null,
            idleReadTimeout: TimeSpan.FromMilliseconds(300));
        server.Start();
        context.Eventually(() => server.ClientCount == 1,
            "peer was not registered", server.Update);

        context.Eventually(() => server.ClientCount == 0,
            "a silent peer must be dropped at the idle deadline", server.Update);
        context.False(silent.Connected, "the timed-out socket must be closed");
    }

    /// <summary>
    /// The counterpart: keepalives must hold a connection open through a period
    /// with no gameplay traffic, so the idle deadline never fires on a live peer.
    /// </summary>
    private static void KeepAlivesHoldIdleConnectionOpen(TestContext context)
    {
        using var listener = new QueueListener();
        using var peer = new MemorySocket();
        peer.Feed(ClientHelloFrame());
        listener.Enqueue(peer);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1, 2, 3 }), null,
            idleReadTimeout: TimeSpan.FromMilliseconds(300));
        server.Start();
        context.Eventually(() => server.ClientCount == 1,
            "peer was not registered", server.Update);

        // Well past the deadline, but never silent for longer than it.
        for (int i = 0; i < 12; i++)
        {
            peer.Feed(EventFrame(Event(0, TimberNetBase.KEEPALIVE_EVENT)));
            Thread.Sleep(100);
            server.Update();
        }

        context.Equal(1, server.ClientCount,
            "keepalives must keep an otherwise idle peer connected");
        context.True(peer.Connected, "a keepalive-fed socket must stay open");
    }

    /// <summary>
    /// Keepalives are wall-clock driven, so they must never reach the hash or the
    /// event stream. If they did, two peers ticking at different real-world rates
    /// would diverge.
    /// </summary>
    private static void KeepAlivesDoNotAffectHashOrEvents(TestContext context)
    {
        using var listener = new QueueListener();
        using var peer = new MemorySocket();
        peer.Feed(ClientHelloFrame());
        listener.Enqueue(peer);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1, 2, 3 }), null);
        server.Start();
        context.Eventually(() => server.ClientCount == 1,
            "peer was not registered", server.Update);

        server.Update();
        int hashBefore = server.Hash;
        int pendingBefore = server.PendingEventCount;

        for (int i = 0; i < 5; i++)
            peer.Feed(EventFrame(Event(0, TimberNetBase.KEEPALIVE_EVENT)));
        context.Eventually(() => peer.PendingInputBytes == 0,
            "keepalive frames were not consumed", server.Update);
        server.Update();

        context.Equal(hashBefore, server.Hash, "keepalives must not change the hash");
        context.Equal(pendingBefore, server.PendingEventCount,
            "keepalives must not enter the event stream");
    }

    private static void SlowPeerDoesNotBlockHealthyPeer(TestContext context)
    {
        using var listener = new QueueListener();
        using var slow = new GatedWriteSocket();
        using var healthy = new MemorySocket();
        slow.Feed(ClientHelloFrame());
        healthy.Feed(ClientHelloFrame());
        listener.Enqueue(slow);
        listener.Enqueue(healthy);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1, 2, 3 }), null);
        server.Start();
        context.Eventually(() => slow.WriteBlocked.IsSet,
            "slow peer never entered blocked write");
        context.Eventually(() => CompleteFrames(healthy.Written).Count >= 4,
            "healthy peer setup was blocked by slow peer");
        List<byte[]> setup = CompleteFrames(healthy.Written);
        JObject state = DecodeEvent(setup[2]);
        healthy.Feed(EventFrame(Ready(state[TimberNetBase.READY_TOKEN_KEY]!.Value<string>()!)));
        context.Eventually(() => server.ClientCount == 2,
            "both peers were not registered", server.Update);

        int before = CompleteFrames(healthy.Written).Count;
        server.DoUserInitiatedEvent(Event(0, "AfterSlowPeer"));
        context.Eventually(() => CompleteFrames(healthy.Written).Count > before,
            "healthy peer did not receive event while other peer was stalled");
    }

    private static void SlowPeerBacklogIsBounded(TestContext context)
    {
        using var listener = new QueueListener();
        using var slow = new GatedWriteSocket();
        slow.Feed(ClientHelloFrame());
        listener.Enqueue(slow);
        using var server = new TimberServer(listener,
            () => Task.FromResult(new byte[] { 1 }), null);
        server.Start();
        context.Eventually(() => slow.WriteBlocked.IsSet && server.ClientCount == 1,
            "slow setup peer was not registered");
        for (int index = 0; index <= TimberServer.MAX_PENDING_OUTBOUND_EVENTS; index++)
            server.DoUserInitiatedEvent(Event(0, "Queued", index));
        context.Eventually(() => server.ClientCount == 0,
            "overflowing outbound peer was not removed", server.Update);
    }

    private static void AuthorizedPayloadIsSnapshot(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 8 }, minimumReady: 1);
        server.Start();
        using var client = ConnectClient(port);
        WaitForMap(context, client);
        client.NotifyLoaded();
        context.Eventually(() => server.AreAllClientsReady,
            "client did not become ready", () => { client.Update(); server.Update(); });
        _ = client.ReadEvents(0);

        JObject original = Event(1, "Snapshot", 7);
        server.DoUserInitiatedEvent(original);
        original["sequence"] = 999;
        context.Eventually(() => client.HasEventsForTick(1),
            "snapshot event was not received", client.Update);
        JObject received = client.ReadEvents(1).Single();
        context.Equal(7, received["sequence"]!.Value<int>(),
            "queued payload changed after authorization");
        context.Equal(server.Hash, client.Hash, "snapshot hash");
    }

    private static void ConcurrentAuthorityPreservesHashes(TestContext context)
    {
        int port = FindPort();
        using var server = NewServer(port, new byte[] { 1, 3, 3, 7 }, minimumReady: 2);
        server.Start();
        using var first = ConnectClient(port);
        using var second = ConnectClient(port);
        WaitForMap(context, first);
        WaitForMap(context, second);
        first.NotifyLoaded();
        second.NotifyLoaded();
        context.Eventually(() => server.AreAllClientsReady,
            "clients did not become ready", () => { first.Update(); second.Update(); server.Update(); });
        _ = first.ReadEvents(0);
        _ = second.ReadEvents(0);

        int sequence = 0;
        Task[] producers = Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            for (int index = 0; index < 40; index++)
            {
                int id = Interlocked.Increment(ref sequence);
                server.DoUserInitiatedEvent(Event(1, "Concurrent", id));
            }
        })).ToArray();
        Task.WaitAll(producers);

        context.Eventually(() =>
                first.PendingEventCount == 320 && second.PendingEventCount == 320,
            "concurrent event queues did not settle",
            () => { first.Update(); second.Update(); });
        List<JObject> firstEvents = first.ReadEvents(1);
        List<JObject> secondEvents = second.ReadEvents(1);
        context.Equal(320, firstEvents.Count);
        context.Equal(320, secondEvents.Count);
        context.SequenceEqual(
            firstEvents.Select(value => value["sequence"]!.Value<int>()),
            secondEvents.Select(value => value["sequence"]!.Value<int>()),
            "authoritative order");
        context.Equal(server.Hash, first.Hash, "first client concurrent hash");
        context.Equal(server.Hash, second.Hash, "second client concurrent hash");
    }

    private static void CloseCancelsAwaitingCheckpoint(TestContext context)
    {
        using var listener = new QueueListener();
        using var socket = new MemorySocket();
        var never = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var server = new TimberServer(listener, () => never.Task, null);
        server.Start();
        socket.Feed(ClientHelloFrame());
        listener.Enqueue(socket);
        context.Eventually(() => server.ClientCount == 1,
            "peer was not registered while checkpoint pending");
        server.Close();
        context.Eventually(() => !socket.Connected,
            "server close did not release checkpoint waiter");
    }

    private static void RandomInvalidHeadersFailClosed(TestContext context)
    {
        for (int iteration = 0; iteration < 64; iteration++)
        {
            int invalidLength = context.Random.Next(2) == 0
                ? -context.Random.Next(1, int.MaxValue)
                : TimberNetBase.MAX_MAP_SIZE + context.Random.Next(1, 1_000_000);
            using var socket = new MemorySocket();
            using var client = NewFastClient(socket);
            socket.Feed(Header(invalidLength));
            client.Start();
            context.Eventually(() => !socket.Connected,
                $"invalid header {invalidLength} stayed connected");
        }
    }

    private static TimberClient NewFastClient(ISocketStream socket)
    {
        if (socket is MemorySocket memory)
            memory.Feed(ServerHelloFrame());
        return new TimberClient(socket,
            TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(1));
    }

    private static TimberServer NewServer(int port, byte[] map, int minimumReady = 0,
        bool initialization = false, int maximumClients = TimberServer.DEFAULT_MAXIMUM_CLIENTS,
        TimeSpan? readyTimeout = null) => new TimberServer(
            new TCPListenerWrapper(port), () => Task.FromResult(map),
            initialization ? () => Event(0, "Init") : null,
            minimumReady, maximumClients, readyTimeout);

    private static TimberClient ConnectClient(int port)
    {
        var client = new TimberClient(new TCPClientWrapper("127.0.0.1", port),
            TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(2));
        client.Start();
        return client;
    }

    private static void WaitForMap(TestContext context, TimberClient client)
    {
        bool received = false;
        client.OnMapReceived += _ => received = true;
        context.Eventually(() => received, "map was not received", client.Update);
    }

    private static RawPeer ConnectRaw(int port, bool hasInitialization = false)
    {
        var client = new TcpClient();
        client.Connect(IPAddress.Loopback, port);
        NetworkStream stream = client.GetStream();
        stream.ReadTimeout = 5000;
        WriteRawFrame(stream, ProtocolCompatibility.Encode(
            ProtocolCompatibility.CreateClientHello(
                ProtocolCompatibility.LocalBuildFingerprint)));
        ProtocolCompatibility.ValidateServerHello(
            ProtocolCompatibility.Decode(ReadRawFrame(stream)),
            ProtocolCompatibility.LocalBuildFingerprint);
        byte[] map = ReadRawFrame(stream);
        JObject state = DecodeEvent(ReadRawFrame(stream));
        JObject? initialization = hasInitialization ? DecodeEvent(ReadRawFrame(stream)) : null;
        JObject sync = DecodeEvent(ReadRawFrame(stream));
        return new RawPeer(client, map, state, initialization, sync);
    }

    private static int FindPort()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static JObject Event(int tick, string type, int? sequence = null)
    {
        var message = new JObject
        {
            [TimberNetBase.TICKS_KEY] = tick,
            [TimberNetBase.TYPE_KEY] = type,
        };
        if (sequence.HasValue)
            message["sequence"] = sequence.Value;
        return message;
    }

    private static JObject State(string token, int hash) => new JObject
    {
        [TimberNetBase.TICKS_KEY] = 0,
        [TimberNetBase.TYPE_KEY] = TimberNetBase.SET_STATE_EVENT,
        [TimberNetBase.READY_TOKEN_KEY] = token,
        ["hash"] = hash,
    };

    private static JObject Ready(string token) => new JObject
    {
        [TimberNetBase.TICKS_KEY] = 0,
        [TimberNetBase.TYPE_KEY] = TimberNetBase.CLIENT_READY_EVENT,
        [TimberNetBase.READY_TOKEN_KEY] = token,
    };

    private static byte[] EventFrame(JObject message) =>
        Frame(CompressionUtils.Compress(message.ToString(Newtonsoft.Json.Formatting.None)));

    private static byte[] ClientHelloFrame() => Frame(ProtocolCompatibility.Encode(
        ProtocolCompatibility.CreateClientHello(
            ProtocolCompatibility.LocalBuildFingerprint)));

    private static byte[] ServerHelloFrame() => Frame(ProtocolCompatibility.Encode(
        ProtocolCompatibility.CreateServerHello(
            ProtocolCompatibility.LocalBuildFingerprint)));

    private static byte[] Header(int length)
    {
        byte[] header = BitConverter.GetBytes(length);
        if (BitConverter.IsLittleEndian)
            Array.Reverse(header);
        return header;
    }

    private static byte[] Frame(byte[] payload) => Header(payload.Length).Concat(payload).ToArray();

    private static JObject DecodeEvent(byte[] payload) =>
        JObject.Parse(CompressionUtils.Decompress(payload));

    private static List<byte[]> CompleteFrames(byte[] bytes)
    {
        var frames = new List<byte[]>();
        int offset = 0;
        while (offset + 4 <= bytes.Length)
        {
            byte[] header = bytes.AsSpan(offset, 4).ToArray();
            if (BitConverter.IsLittleEndian)
                Array.Reverse(header);
            int length = BitConverter.ToInt32(header, 0);
            if (length < 0 || offset + 4L + length > bytes.Length)
                break;
            offset += 4;
            frames.Add(bytes.AsSpan(offset, length).ToArray());
            offset += length;
        }
        return frames;
    }

    private static byte[] ReadRawFrame(NetworkStream stream)
    {
        byte[] header = ReadExactly(stream, 4);
        if (BitConverter.IsLittleEndian)
            Array.Reverse(header);
        int length = BitConverter.ToInt32(header, 0);
        if (length < 0)
            throw new InvalidDataException($"Negative frame length {length}.");
        return ReadExactly(stream, length);
    }

    private static void WriteRawFrame(Stream stream, byte[] payload)
    {
        byte[] frame = Frame(payload);
        stream.Write(frame, 0, frame.Length);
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

    private sealed class ExposedNet : TimberNetBase
    {
        public IReadOnlyList<int> PendingTicks => receivedEvents.Select(GetTick).ToList();
        public void Insert(JObject message) => InsertInScript(message, receivedEvents);
        public void SendFrame(ISocketStream socket, byte[] payload) => SendDataWithLength(socket, payload);
        public bool SendMessage(ISocketStream socket, JObject message) => SendEvent(socket, message);
    }

    private class MemorySocket : ISocketStream, IDisposable
    {
        private readonly ConcurrentQueue<byte[]> incoming = new ConcurrentQueue<byte[]>();
        private readonly SemaphoreSlim available = new SemaphoreSlim(0);
        private readonly CancellationTokenSource closed = new CancellationTokenSource();
        private readonly MemoryStream written = new MemoryStream();
        private readonly object writeLock = new object();
        private byte[]? current;
        private int currentOffset;
        private int connected = 1;
        private int inputComplete;
        private long pendingInputBytes;

        public MemorySocket(int maxChunkSize = 8192, int maxBytesPerSecond = int.MaxValue)
        {
            MaxChunkSize = maxChunkSize;
            MaxBytesPerSecond = maxBytesPerSecond;
        }

        public bool Connected => Volatile.Read(ref connected) != 0;
        public string? Name => "memory";
        /// <summary>
        /// Null by default, matching a transport that cannot identify its peer.
        /// Set it to model Steam, where a reconnect is recognizable.
        /// </summary>
        public string? PeerIdentity { get; set; }
        public int MaxChunkSize { get; }
        public int MaxBytesPerSecond { get; }
        public long PendingInputBytes => Interlocked.Read(ref pendingInputBytes);
        public byte[] Written { get { lock (writeLock) return written.ToArray(); } }

        public virtual Task ConnectAsync() => Task.CompletedTask;

        public void Feed(byte[] bytes)
        {
            if (bytes == null)
                throw new ArgumentNullException(nameof(bytes));
            if (!Connected)
                return;
            incoming.Enqueue(bytes.ToArray());
            Interlocked.Add(ref pendingInputBytes, bytes.Length);
            available.Release();
        }

        public void CompleteInput()
        {
            Interlocked.Exchange(ref inputComplete, 1);
            available.Release();
        }

        public int Read(byte[] buffer, int offset, int count)
        {
            if (count == 0)
                return 0;
            while (current == null || currentOffset == current.Length)
            {
                current = null;
                currentOffset = 0;
                if (incoming.TryDequeue(out current))
                    break;
                if (Volatile.Read(ref inputComplete) != 0)
                    return 0;
                try { available.Wait(closed.Token); }
                catch (OperationCanceledException) { throw new IOException("Socket closed."); }
            }
            int length = Math.Min(count, current!.Length - currentOffset);
            Array.Copy(current, currentOffset, buffer, offset, length);
            currentOffset += length;
            Interlocked.Add(ref pendingInputBytes, -length);
            return length;
        }

        public virtual void Write(byte[] buffer, int offset, int count)
        {
            if (!Connected)
                throw new IOException("Socket closed.");
            lock (writeLock)
                written.Write(buffer, offset, count);
        }

        public virtual void Close()
        {
            if (Interlocked.Exchange(ref connected, 0) == 0)
                return;
            closed.Cancel();
            try { available.Release(); } catch { }
        }

        public void Dispose()
        {
            Close();
            available.Dispose();
            closed.Dispose();
            written.Dispose();
        }
    }

    private sealed class GatedWriteSocket : MemorySocket
    {
        private readonly ManualResetEventSlim release = new ManualResetEventSlim(false);
        private int writeCalls;
        public ManualResetEventSlim WriteBlocked { get; } = new ManualResetEventSlim(false);

        public override void Write(byte[] buffer, int offset, int count)
        {
            // Let the server hello header and payload through, then stall the map.
            if (Interlocked.Increment(ref writeCalls) > 2 && !release.IsSet)
            {
                WriteBlocked.Set();
                release.Wait();
            }
            base.Write(buffer, offset, count);
        }

        public override void Close()
        {
            release.Set();
            base.Close();
        }
    }

    private sealed class QueueListener : ISocketListener, IDisposable
    {
        private readonly ConcurrentQueue<ISocketStream> sockets = new ConcurrentQueue<ISocketStream>();
        private readonly SemaphoreSlim available = new SemaphoreSlim(0);
        private readonly CancellationTokenSource stopped = new CancellationTokenSource();
        private int started;

        public void Enqueue(ISocketStream socket)
        {
            sockets.Enqueue(socket);
            available.Release();
        }

        public void Start() => Interlocked.Exchange(ref started, 1);

        public ISocketStream AcceptClient()
        {
            if (Volatile.Read(ref started) == 0)
                throw new InvalidOperationException("Listener not started.");
            available.Wait(stopped.Token);
            if (!sockets.TryDequeue(out ISocketStream? socket))
                throw new IOException("Accept wakeup had no socket.");
            return socket;
        }

        public void Stop()
        {
            stopped.Cancel();
            try { available.Release(); } catch { }
        }

        public void Dispose()
        {
            Stop();
            available.Dispose();
            stopped.Dispose();
        }
    }

    private sealed class RawPeer : IDisposable
    {
        public RawPeer(TcpClient client, byte[] map, JObject state,
            JObject? initialization, JObject syncComplete)
        {
            Client = client;
            Map = map;
            State = state;
            Initialization = initialization;
            SyncComplete = syncComplete;
        }

        public TcpClient Client { get; }
        public byte[] Map { get; }
        public JObject State { get; }
        public JObject? Initialization { get; }
        public JObject SyncComplete { get; }
        public string Token => State[TimberNetBase.READY_TOKEN_KEY]!.Value<string>()!;

        public void Send(JObject message)
        {
            byte[] frame = EventFrame(message);
            Client.GetStream().Write(frame, 0, frame.Length);
        }

        public void Dispose() => Client.Dispose();
    }
}
