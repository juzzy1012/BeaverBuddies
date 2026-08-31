using Newtonsoft.Json.Linq;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace TimberNet
{
    public class TimberServer : TimberNetBase
    {
        public const int DEFAULT_MAXIMUM_CLIENTS = 32;
        public const int MAX_PENDING_OUTBOUND_EVENTS = 4096;

        /// <summary>
        /// Disabled by default, and it must stay that way until the deadline can
        /// tell "the peer is gone" apart from "nobody is pumping the transport".
        /// The Steam transport only delivers packets when the game's main thread
        /// calls SteamPacketListener.Update, so a peer loading a save blocks that
        /// thread for tens of seconds while remaining perfectly healthy. A
        /// wall-clock deadline killed those connections. Stale peers are instead
        /// handled by EvictSupersededPeerLocked when the peer reconnects.
        /// Tests pass an explicit timeout to exercise the deadline itself.
        /// </summary>
        public static readonly TimeSpan DefaultIdleReadTimeout = Timeout.InfiniteTimeSpan;

        private sealed class Peer : IDisposable
        {
            private int disposed;

            public Peer(ISocketStream socket, string readyToken)
            {
                Socket = socket;
                ReadyToken = readyToken;
                Outbound = new BlockingCollection<JObject>(
                    new ConcurrentQueue<JObject>(), MAX_PENDING_OUTBOUND_EVENTS);
            }

            public ISocketStream Socket { get; }
            public string ReadyToken { get; }
            public BlockingCollection<JObject> Outbound { get; }
            public CancellationTokenSource Lifetime { get; } = new CancellationTokenSource();
            public bool SetupComplete { get; set; }
            public bool SyncMarkerSent { get; set; }
            public bool Ready { get; set; }

            public void Dispose()
            {
                if (Interlocked.Exchange(ref disposed, 1) != 0)
                    return;
                try { Outbound.CompleteAdding(); } catch { }
                Lifetime.Cancel();
                Socket.Close();
            }
        }

        private sealed class SessionSnapshot
        {
            public SessionSnapshot(byte[] map, int stateHash, JObject? initializationEvent)
            {
                Map = map;
                StateHash = stateHash;
                InitializationEvent = initializationEvent;
            }

            public byte[] Map { get; }
            public int StateHash { get; }
            public JObject? InitializationEvent { get; }
        }

        private readonly Dictionary<ISocketStream, Peer> peers =
            new Dictionary<ISocketStream, Peer>();
        private readonly object peerLock = new object();
        private readonly ISocketListener listener;
        private readonly int maximumClients;
        private readonly TimeSpan readyTimeout;
        private readonly TimeSpan handshakeTimeout;
        private readonly TimeSpan idleReadTimeout;
        private readonly CancellationTokenSource lifetime = new CancellationTokenSource();

        private Func<Task<byte[]>> mapProvider;
        private Func<JObject>? initEventProvider;
        private Task<SessionSnapshot>? sessionSnapshot;
        private int minimumReadyClients;
        private int coordinatedRestartRequested;
        private long nextReadyToken;
        private bool gameStarted;
        private string? errorMessage;

        public event Action? OnLateJoinRequested;

        public int ClientCount
        {
            get
            {
                lock (peerLock)
                {
                    RemoveDisconnectedPeersLocked();
                    return peers.Count;
                }
            }
        }

        public bool AreAllClientsReady
        {
            get
            {
                lock (peerLock)
                {
                    RemoveDisconnectedPeersLocked();
                    return AreAllClientsReadyLocked();
                }
            }
        }

        public bool IsAcceptingClients
        {
            get
            {
                lock (peerLock)
                    return !IsStopped && errorMessage == null && !gameStarted;
            }
        }

        public int MinimumReadyClients => Volatile.Read(ref minimumReadyClients);

        public TimberServer(
            ISocketListener listener,
            Func<Task<byte[]>> mapProvider,
            Func<JObject>? initEventProvider,
            int minimumReadyClients = 0,
            int maximumClients = DEFAULT_MAXIMUM_CLIENTS,
            TimeSpan? readyTimeout = null,
            TimeSpan? frameReadTimeout = null,
            TimeSpan? handshakeTimeout = null,
            string? buildFingerprint = null,
            TimeSpan? idleReadTimeout = null)
            : base(frameReadTimeout, buildFingerprint)
        {
            this.listener = listener ?? throw new ArgumentNullException(nameof(listener));
            this.mapProvider = mapProvider ?? throw new ArgumentNullException(nameof(mapProvider));
            this.initEventProvider = initEventProvider;
            if (minimumReadyClients < 0)
                throw new ArgumentOutOfRangeException(nameof(minimumReadyClients));
            if (maximumClients <= 0)
                throw new ArgumentOutOfRangeException(nameof(maximumClients));
            this.minimumReadyClients = minimumReadyClients;
            this.maximumClients = maximumClients;
            this.readyTimeout = readyTimeout ?? TimeSpan.FromMinutes(5);
            if (this.readyTimeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(readyTimeout));
            this.handshakeTimeout = handshakeTimeout ?? TimeSpan.FromSeconds(10);
            if (this.handshakeTimeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(handshakeTimeout));
            this.idleReadTimeout = idleReadTimeout ?? DefaultIdleReadTimeout;
            if (this.idleReadTimeout <= TimeSpan.Zero &&
                this.idleReadTimeout != Timeout.InfiniteTimeSpan)
            {
                throw new ArgumentOutOfRangeException(nameof(idleReadTimeout));
            }
        }

        protected override TimeSpan GetIdleReadTimeout(ISocketStream stream) =>
            idleReadTimeout;

        public List<string?> GetConnectedClients()
        {
            lock (peerLock)
            {
                RemoveDisconnectedPeersLocked();
                return peers.Keys.Select(client => client.Name).ToList();
            }
        }

        public void UpdateProviders(
            Func<Task<byte[]>> mapProvider,
            Func<JObject>? initEventProvider)
        {
            if (mapProvider == null)
                throw new ArgumentNullException(nameof(mapProvider));
            lock (peerLock)
            {
                if (Started)
                    throw new InvalidOperationException(
                        "Providers cannot be changed after the synchronization epoch starts.");
                this.mapProvider = mapProvider;
                this.initEventProvider = initEventProvider;
            }
        }

        public bool TrySealSession()
        {
            lock (peerLock)
            {
                RemoveDisconnectedPeersLocked();
                if (gameStarted)
                    return true;
                if (!AreAllClientsReadyLocked())
                    return false;
                gameStarted = true;
            }
            Log("Session is sealed; future joins will create a coordinated checkpoint");
            return true;
        }

        public void MarkGameStarted()
        {
            if (!TrySealSession())
                Log("Session could not be sealed because the ready cohort is incomplete");
        }

        public bool TryAllowStartingWithReadyClients()
        {
            lock (peerLock)
            {
                RemoveDisconnectedPeersLocked();
                // Never turn Start Game into a race against map loading. Starting
                // with an attached, unready peer guarantees that peer misses tick
                // zero. Likewise, a coordinated rehost expecting clients must not
                // seal an empty cohort before their reconnect reaches the listener.
                if (peers.Values.Any(peer => !peer.Ready) ||
                    (minimumReadyClients > 0 && peers.Count == 0))
                {
                    Log("Start requested; waiting for connected clients to finish loading");
                    return false;
                }

                minimumReadyClients = peers.Count;
                Log($"Ready barrier reduced to {minimumReadyClients}; " +
                    "starting with the clients that are fully loaded");
                return true;
            }
        }

        public void CancelSessionRestart()
        {
            Interlocked.Exchange(ref coordinatedRestartRequested, 0);
        }

        public void NotifySessionRestart()
        {
            JObject message = CreateControlMessage(SESSION_RESTART_EVENT);
            BroadcastWithoutHash(message);
        }

        protected override void ReceiveEvent(ISocketStream source, JObject message)
        {
            string type = GetType(message);
            lock (peerLock)
            {
                if (!peers.TryGetValue(source, out Peer? peer))
                    throw new InvalidDataException("Message came from an unregistered peer.");

                if (type == CLIENT_READY_EVENT)
                {
                    JToken? token = message[READY_TOKEN_KEY];
                    if (!peer.SyncMarkerSent || token == null ||
                        token.Type != JTokenType.String ||
                        !string.Equals(token.Value<string>(), peer.ReadyToken,
                            StringComparison.Ordinal))
                    {
                        throw new InvalidDataException(
                            "ClientReady was early or did not match the sending peer.");
                    }
                    if (!peer.Ready)
                    {
                        peer.Ready = true;
                        Log($"Client finished loading ({peers.Values.Count(value => value.Ready)}/" +
                            $"{peers.Count})");
                    }
                    return;
                }

                if (!peer.Ready)
                    throw new InvalidDataException("A peer sent gameplay data before becoming ready.");
                if (type == SET_STATE_EVENT || type == SYNC_COMPLETE_EVENT ||
                    type == SESSION_RESTART_EVENT || type == HEARTBEAT_EVENT)
                {
                    throw new InvalidDataException(
                        $"A client is not allowed to send the {type} control message.");
                }

                message[TICKS_KEY] = TickCount;
                base.ReceiveEvent(source, message);
            }
        }

        public override void Start()
        {
            base.Start();

            Task<byte[]> mapTask;
            try
            {
                mapTask = mapProvider() ?? throw new InvalidOperationException(
                    "Map provider returned a null task.");
                sessionSnapshot = InitializeSession(mapTask, lifetime.Token);
                if (sessionSnapshot.IsCompleted)
                    _ = sessionSnapshot.GetAwaiter().GetResult();
                listener.Start();
            }
            catch
            {
                base.Close();
                lifetime.Cancel();
                try { listener.Stop(); } catch { }
                throw;
            }

            Log("Server started listening");
            if (listener is MultiSocketListener multiSocketListener)
            {
                foreach (Exception failure in multiSocketListener.StartFailures)
                    Log($"A network transport could not start; continuing with the others: {failure}");
            }

            StartLongRunning(AcceptLoop);
            _ = Task.Run(KeepAliveLoop);
        }

        /// <summary>
        /// Proves the host is still alive while it is paused or otherwise not
        /// producing tick traffic, so a client's idle deadline only fires when
        /// the host is genuinely unreachable.
        /// </summary>
        private async Task KeepAliveLoop()
        {
            try
            {
                while (!IsStopped)
                {
                    await Task.Delay(KeepAliveInterval, lifetime.Token).ConfigureAwait(false);
                    if (IsStopped)
                        return;
                    JObject probe = CreateControlMessage(KEEPALIVE_EVENT);
                    List<Peer> overflowed = new List<Peer>();
                    lock (peerLock)
                    {
                        RemoveDisconnectedPeersLocked();
                        foreach (Peer peer in peers.Values)
                        {
                            // Before setup completes the peer has no send loop, so
                            // a queued probe would just sit in the backlog.
                            if (!peer.SetupComplete)
                                continue;
                            if (!TryQueueLocked(peer, (JObject)probe.DeepClone()))
                                overflowed.Add(peer);
                        }
                    }
                    foreach (Peer peer in overflowed)
                    {
                        Log($"Dropping {DescribePeer(peer)}: outbound backlog is full");
                        RemovePeer(peer);
                    }
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception exception)
            {
                Log($"Keepalive loop stopped: {exception.Message}");
            }
        }

        /// <summary>
        /// Unregisters a lingering peer that the incoming connection replaces. A
        /// peer connecting again proves its previous socket is dead, even when
        /// the transport has not detected that yet. Without this the stale entry
        /// keeps counting toward the ready barrier, so the coordinated rehost
        /// waits for a client that has, in fact, already come back - which is
        /// what forced hosts to rehost by hand.
        /// </summary>
        private Peer? EvictSupersededPeerLocked(ISocketStream client)
        {
            string? identity = client.PeerIdentity;
            if (string.IsNullOrEmpty(identity))
                return null;

            Peer? stale = peers.Values.FirstOrDefault(peer =>
                !ReferenceEquals(peer.Socket, client) &&
                string.Equals(peer.Socket.PeerIdentity, identity, StringComparison.Ordinal));
            if (stale == null)
                return null;

            peers.Remove(stale.Socket);
            return stale;
        }

        private static string DescribePeer(Peer peer) =>
            $"client '{peer.Socket.Name ?? "unknown"}'";

        private async Task<SessionSnapshot> InitializeSession(
            Task<byte[]> mapTask, CancellationToken cancellationToken)
        {
            byte[] providedMap = await mapTask.ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            if (providedMap == null || providedMap.Length == 0 ||
                providedMap.Length > MAX_MAP_SIZE)
            {
                throw new InvalidOperationException(
                    $"Map size must be between 1 and {MAX_MAP_SIZE} bytes.");
            }

            byte[] map = providedMap.ToArray();
            JObject? initialization = null;
            int stateHash;
            lock (peerLock)
            {
                cancellationToken.ThrowIfCancellationRequested();
                AddFileToHash(map);
                stateHash = Hash;
                if (initEventProvider != null)
                {
                    JObject supplied = initEventProvider() ?? throw new InvalidOperationException(
                        "Initialization provider returned null.");
                    initialization = (JObject)supplied.DeepClone();
                    _ = GetType(initialization);
                    _ = GetTick(initialization);
                    base.DoUserInitiatedEvent(initialization);
                }
            }
            return new SessionSnapshot(map, stateHash, initialization);
        }

        private void AcceptLoop()
        {
            while (!IsStopped)
            {
                try
                {
                    Log("Accepting client...");
                    ISocketStream client = listener.AcceptClient();
                    if (client == null)
                        throw new IOException("Listener returned a null client.");
                    if (IsStopped)
                    {
                        client.Close();
                        break;
                    }
                    _ = Task.Run(() => SetUpClient(client));
                }
                catch (Exception exception)
                {
                    if (!IsStopped)
                        Log($"Error accepting client: {exception}");
                }
            }
        }

        private async Task SetUpClient(ISocketStream client)
        {
            Peer? peer = null;
            bool listenerOwnsPeer = false;
            try
            {
                if (!PerformCompatibilityHandshake(client))
                    return;

                string? rejection;
                bool requestRestart;
                Peer? superseded;
                lock (peerLock)
                {
                    RemoveDisconnectedPeersLocked();
                    superseded = EvictSupersededPeerLocked(client);
                    requestRestart = gameStarted;
                    rejection = GetRejectionLocked();
                    if (rejection == null)
                    {
                        // Guid.NewGuid is patched by BeaverBuddies' deterministic
                        // RNG guard. A source-bound monotonic token is sufficient
                        // here and does not touch game randomness off-tick.
                        string readyToken = Interlocked.Increment(ref nextReadyToken)
                            .ToString("X16", CultureInfo.InvariantCulture);
                        peer = new Peer(client, readyToken);
                        peers.Add(client, peer);
                        Log($"Registered {DescribePeer(peer)}; " +
                            $"{peers.Count} client(s) connected");
                    }
                }

                if (superseded != null)
                {
                    Log($"Superseded {DescribePeer(superseded)}: the same peer reconnected");
                    superseded.Dispose();
                }

                if (rejection != null)
                {
                    Log($"Rejected client '{client.Name ?? "unknown"}': {rejection}");
                    if (requestRestart)
                        RequestCoordinatedRestart();
                    SendErrorMessage(client, rejection);
                    return;
                }

                SessionSnapshot snapshot = await AwaitSnapshot(lifetime.Token).ConfigureAwait(false);
                lifetime.Token.ThrowIfCancellationRequested();
                if (!client.Connected)
                    throw new IOException("Client disconnected during setup.");

                SendMap(client, snapshot.Map);
                SendState(client, snapshot.StateHash, peer!.ReadyToken);
                if (snapshot.InitializationEvent != null)
                    SendEvent(client, (JObject)snapshot.InitializationEvent.DeepClone());

                lock (peerLock)
                {
                    if (IsStopped || !peers.TryGetValue(client, out Peer? current) ||
                        !ReferenceEquals(current, peer))
                    {
                        throw new OperationCanceledException("Session closed during client setup.");
                    }
                    peer.SetupComplete = true;
                    if (!TryQueueLocked(peer, CreateControlMessage(SYNC_COMPLETE_EVENT)))
                        throw new IOException("Client setup backlog exceeded its limit.");
                }

                StartLongRunning(() => SendLoop(peer));
                // Synchronous socket reads must not consume ThreadPool workers;
                // enough simultaneous clients can otherwise starve setup and
                // timer continuations before .NET grows the pool.
                listenerOwnsPeer = true;
                StartLongRunning(() => ListenToPeer(peer));
            }
            catch (Exception exception)
            {
                if (!IsStopped)
                    Log($"Client setup failed: {exception}");
            }
            finally
            {
                if (peer != null)
                {
                    if (!listenerOwnsPeer)
                        RemovePeer(peer);
                }
                else
                {
                    client.Close();
                }
            }
        }

        private bool PerformCompatibilityHandshake(ISocketStream client)
        {
            using (var timeout = new CancellationTokenSource())
            {
                int finished = 0;
                _ = Task.Delay(handshakeTimeout, timeout.Token).ContinueWith(
                    _ =>
                    {
                        if (Interlocked.CompareExchange(ref finished, 1, 0) == 0)
                            client.Close();
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously |
                        TaskContinuationOptions.OnlyOnRanToCompletion,
                    TaskScheduler.Default);

                try
                {
                    if (!TryReadLength(client, out int length))
                        throw new IOException(
                            "Client closed before sending its compatibility handshake.");
                    ValidateFrameLength(length, MAX_HANDSHAKE_SIZE,
                        "compatibility handshake");
                    JObject hello = ProtocolCompatibility.Decode(
                        ReadFramePayload(client, length));
                    ProtocolCompatibility.ValidateClientHello(hello, BuildFingerprint);

                    if (Interlocked.CompareExchange(ref finished, 1, 0) != 0)
                        throw new TimeoutException(
                            "Client compatibility handshake exceeded its deadline.");
                    timeout.Cancel();

                    byte[] response = ProtocolCompatibility.Encode(
                        ProtocolCompatibility.CreateServerHello(BuildFingerprint));
                    SendDataWithLength(client, response);
                    Log($"Compatibility handshake accepted for {client.Name ?? "peer"} " +
                        $"({ProtocolCompatibility.DescribeFingerprint(BuildFingerprint)})");
                    return true;
                }
                catch (Exception exception)
                {
                    bool ownsFailure = Interlocked.CompareExchange(ref finished, 1, 0) == 0;
                    timeout.Cancel();
                    string error =
                        ProtocolCompatibility.FailurePrefix + " Install the exact " +
                        $"same mod package on both computers. {exception.Message}";
                    Log(error);
                    if (ownsFailure && client.Connected)
                    {
                        try { SendErrorMessage(client, error); }
                        catch (Exception sendException)
                        {
                            Log($"Could not send compatibility rejection: {sendException.Message}");
                        }
                    }
                    client.Close();
                    return false;
                }
            }
        }

        private void ListenToPeer(Peer peer)
        {
            try
            {
                StartListening(peer.Socket, false);
            }
            finally
            {
                RemovePeer(peer);
            }
        }

        private static void StartLongRunning(Action action)
        {
            _ = Task.Factory.StartNew(action, CancellationToken.None,
                TaskCreationOptions.LongRunning, TaskScheduler.Default);
        }

        private async Task<SessionSnapshot> AwaitSnapshot(CancellationToken cancellationToken)
        {
            Task<SessionSnapshot> snapshot = sessionSnapshot ??
                throw new InvalidOperationException("Session snapshot was not initialized.");
            Task cancellation = Task.Delay(Timeout.Infinite, cancellationToken);
            Task completed = await Task.WhenAny(snapshot, cancellation).ConfigureAwait(false);
            if (completed != snapshot)
                cancellationToken.ThrowIfCancellationRequested();
            return await snapshot.ConfigureAwait(false);
        }

        private string? GetRejectionLocked()
        {
            if (IsStopped)
                return "The host is shutting down.";
            if (errorMessage != null)
                return errorMessage;
            if (gameStarted)
                return SESSION_RESTART_REQUIRED;
            if (peers.Count >= maximumClients)
                return $"The host has reached its {maximumClients}-client limit.";
            return null;
        }

        private void SendLoop(Peer peer)
        {
            try
            {
                foreach (JObject message in peer.Outbound.GetConsumingEnumerable(
                    peer.Lifetime.Token))
                {
                    if (!SendEvent(peer.Socket, message))
                        break;
                    if (GetType(message) == SYNC_COMPLETE_EVENT)
                    {
                        lock (peerLock)
                            peer.SyncMarkerSent = true;
                        _ = Task.Run(() => ReadyTimeoutLoop(peer));
                    }
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception exception)
            {
                Log($"Client send loop failed: {exception}");
            }
            finally
            {
                peer.Socket.Close();
            }
        }

        private async Task ReadyTimeoutLoop(Peer peer)
        {
            try
            {
                await Task.Delay(readyTimeout, peer.Lifetime.Token).ConfigureAwait(false);
                bool timedOut;
                lock (peerLock)
                    timedOut = peers.TryGetValue(peer.Socket, out Peer? current) &&
                        ReferenceEquals(current, peer) && !peer.Ready;
                if (timedOut)
                {
                    Log("Client did not become ready before the loading deadline");
                    RemovePeer(peer);
                }
            }
            catch (OperationCanceledException)
            {
            }
        }

        private void RequestCoordinatedRestart()
        {
            if (Interlocked.CompareExchange(ref coordinatedRestartRequested, 1, 0) != 0)
                return;

            Log("Late join requested; scheduling a coordinated checkpoint reload");
            Action? handlers = OnLateJoinRequested;
            if (handlers == null)
                return;
            try
            {
                foreach (Action handler in handlers.GetInvocationList())
                    handler();
            }
            catch (Exception exception)
            {
                Interlocked.Exchange(ref coordinatedRestartRequested, 0);
                Log($"Late-join callback failed: {exception}");
            }
        }

        public void StopAcceptingClients(string errorMessage)
        {
            if (string.IsNullOrWhiteSpace(errorMessage))
                throw new ArgumentException("An error message is required.", nameof(errorMessage));
            lock (peerLock)
                this.errorMessage = errorMessage;
        }

        private void RemovePeer(Peer peer)
        {
            bool removed;
            int remaining;
            lock (peerLock)
            {
                removed = peers.TryGetValue(peer.Socket, out Peer? current) &&
                    ReferenceEquals(current, peer) && peers.Remove(peer.Socket);
                remaining = peers.Count;
            }
            if (!removed)
                return;
            // Peer churn used to be entirely silent, which left host logs with no
            // trace of a client leaving and nothing to diagnose afterwards.
            Log($"Removed {DescribePeer(peer)}; {remaining} client(s) remain");
            peer.Dispose();
        }

        private void RemoveDisconnectedPeersLocked()
        {
            List<Peer> disconnected = peers.Values
                .Where(peer => !peer.Socket.Connected).ToList();
            foreach (Peer peer in disconnected)
            {
                peers.Remove(peer.Socket);
                peer.Dispose();
            }
            if (disconnected.Count > 0)
            {
                Log($"Dropped {disconnected.Count} disconnected client(s) " +
                    $"({string.Join(", ", disconnected.Select(DescribePeer))}); " +
                    $"{peers.Count} client(s) remain");
            }
        }

        private bool AreAllClientsReadyLocked() =>
            // The ready barrier protects tick zero and is deliberately one-way.
            // A peer disconnecting after the cohort was sealed must not freeze
            // the authoritative simulation; its reconnect is handled as a new
            // coordinated checkpoint epoch instead.
            gameStarted ||
            (peers.Count >= minimumReadyClients && peers.Values.All(peer => peer.Ready));

        private void SendErrorMessage(ISocketStream client, string message)
        {
            byte[] payload = MessageToBuffer(message);
            if (payload.Length > MAX_ERROR_SIZE)
                throw new InvalidOperationException("Error response exceeds the protocol limit.");

            lock (client)
            {
                SendLength(client, 0);
                SendDataWithLength(client, payload);
            }
        }

        private void SendMap(ISocketStream client, byte[] mapBytes)
        {
            Log($"Sending map with length {mapBytes.Length}");
            SendDataWithLength(client, mapBytes);
            Log($"Sent map with length {mapBytes.Length} and Hash: {GetHashCode(mapBytes):X8}");
        }

        private void SendState(ISocketStream client, int stateHash, string readyToken)
        {
            JObject message = new JObject
            {
                [TICKS_KEY] = 0,
                [TYPE_KEY] = SET_STATE_EVENT,
                ["hash"] = stateHash,
                [READY_TOKEN_KEY] = readyToken,
            };
            if (!SendEvent(client, message))
                throw new IOException("Could not send client state.");
        }

        public override void DoUserInitiatedEvent(JObject message)
        {
            if (message == null)
                throw new ArgumentNullException(nameof(message));
            List<Peer> overflowed = new List<Peer>();
            lock (peerLock)
            {
                Task<SessionSnapshot>? snapshot = sessionSnapshot;
                if (snapshot == null || !snapshot.IsCompletedSuccessfully)
                    throw new InvalidOperationException(
                        "Authoritative events cannot be sent before the checkpoint is ready.");

                JObject authorized = (JObject)message.DeepClone();
                base.DoUserInitiatedEvent(authorized);
                RemoveDisconnectedPeersLocked();
                foreach (Peer peer in peers.Values)
                {
                    if (!TryQueueLocked(peer, (JObject)authorized.DeepClone()))
                        overflowed.Add(peer);
                }
            }
            overflowed.ForEach(RemovePeer);
        }

        private void BroadcastWithoutHash(JObject message)
        {
            List<Peer> overflowed = new List<Peer>();
            lock (peerLock)
            {
                RemoveDisconnectedPeersLocked();
                foreach (Peer peer in peers.Values)
                {
                    if (!TryQueueLocked(peer, (JObject)message.DeepClone()))
                        overflowed.Add(peer);
                }
            }
            overflowed.ForEach(RemovePeer);
        }

        private static bool TryQueueLocked(Peer peer, JObject message)
        {
            try { return peer.Outbound.TryAdd(message); }
            catch (InvalidOperationException) { return false; }
        }

        private JObject CreateControlMessage(string type) => new JObject
        {
            [TICKS_KEY] = TickCount,
            [TYPE_KEY] = type,
        };

        public override void Close()
        {
            base.Close();
            lifetime.Cancel();
            try { listener.Stop(); }
            catch (Exception exception) { Log(exception.ToString()); }

            List<Peer> snapshot;
            lock (peerLock)
            {
                snapshot = peers.Values.ToList();
                peers.Clear();
            }
            snapshot.ForEach(peer => peer.Dispose());
        }

        public void SendHeartbeat()
        {
            DoUserInitiatedEvent(CreateControlMessage(HEARTBEAT_EVENT));
        }
    }
}
