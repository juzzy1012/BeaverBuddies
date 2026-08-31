using Newtonsoft.Json.Linq;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace TimberNet
{
    public class ConnectionFailureException : Exception
    {
        public ConnectionFailureException() : base("Client connection timed out") { }
    }

    public class TimberClient : TimberNetBase
    {
        public static readonly TimeSpan DefaultConnectionTimeout = TimeSpan.FromSeconds(3);
        public static readonly TimeSpan DefaultInitialResponseTimeout = TimeSpan.FromSeconds(30);
        public static readonly TimeSpan DefaultFrameReadTimeout = TimeSpan.FromMinutes(2);

        /// <summary>
        /// Disabled by default. See TimberServer.DefaultIdleReadTimeout: the
        /// Steam transport is pumped from the game's main thread, so a client
        /// loading a save receives nothing for as long as the load takes, no
        /// matter how healthy the host is. A wall-clock deadline tore down those
        /// connections mid-load, and the reconnect that followed corrupted the
        /// host's view of the stream.
        /// </summary>
        public static readonly TimeSpan DefaultIdleReadTimeout = Timeout.InfiniteTimeSpan;

        private readonly ISocketStream client;
        private readonly TimeSpan connectionTimeout;
        private readonly TimeSpan initialResponseTimeout;
        private readonly TimeSpan idleReadTimeout;
        private string? readyToken;
        private bool hasFinishedLoading;
        private bool readyNotificationSent;
        private bool synchronizationComplete;
        private bool stateReceived;
        private int initialResponseState;
        private int mapTransferComplete;
        private readonly CancellationTokenSource responseTimeoutSource =
            new CancellationTokenSource();
        private readonly CancellationTokenSource keepAliveSource =
            new CancellationTokenSource();

        public event Action? OnSessionRestart;

        public override bool ShouldTick => base.ShouldTick && receivedEvents.Count > 0;

        public TimberClient(
            ISocketStream client,
            TimeSpan? connectionTimeout = null,
            TimeSpan? initialResponseTimeout = null,
            TimeSpan? frameReadTimeout = null,
            string? buildFingerprint = null,
            TimeSpan? idleReadTimeout = null)
            : base(frameReadTimeout ?? DefaultFrameReadTimeout, buildFingerprint)
        {
            this.client = client ?? throw new ArgumentNullException(nameof(client));
            this.connectionTimeout = connectionTimeout ?? DefaultConnectionTimeout;
            this.initialResponseTimeout =
                initialResponseTimeout ?? DefaultInitialResponseTimeout;
            this.idleReadTimeout = idleReadTimeout ?? DefaultIdleReadTimeout;
            if (this.connectionTimeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(connectionTimeout));
            if (this.initialResponseTimeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(initialResponseTimeout));
            if (this.idleReadTimeout <= TimeSpan.Zero &&
                this.idleReadTimeout != Timeout.InfiniteTimeSpan)
            {
                throw new ArgumentOutOfRangeException(nameof(idleReadTimeout));
            }
            OnMapTransferStarted += _ => CompleteInitialResponse();
            OnError += _ => CompleteInitialResponse();
        }

        public override void DoUserInitiatedEvent(JObject message)
        {
            // Don't actually do the event (i.e. add it to the hash)
            // Wait for the server to confirm w/ adjusted Tick
            SendEvent(client, message);
        }

        protected override void ReceiveEvent(JObject message)
        {
            string type = GetType(message);
            if (type == SET_STATE_EVENT)
            {
                if (stateReceived)
                    throw new InvalidDataException("The host sent SetState more than once.");
                JToken? token = message[READY_TOKEN_KEY];
                if (token == null || token.Type != JTokenType.String ||
                    string.IsNullOrWhiteSpace(token.Value<string>()))
                {
                    throw new InvalidDataException("SetState did not contain a valid ready token.");
                }
                stateReceived = true;
                readyToken = token.Value<string>();
                TryNotifyLoaded();
            }
            else if (type == SYNC_COMPLETE_EVENT)
            {
                if (!stateReceived)
                    throw new InvalidDataException("SyncComplete arrived before SetState.");
                if (synchronizationComplete)
                    throw new InvalidDataException("The host sent SyncComplete more than once.");
                synchronizationComplete = true;
                TryNotifyLoaded();
                return;
            }
            else if (type == SESSION_RESTART_EVENT)
            {
                Log("Host requested a coordinated session reload");
                InvokeSessionRestartSafely();
                return;
            }
            else if (type == CLIENT_READY_EVENT)
            {
                throw new InvalidDataException("A server cannot send ClientReady.");
            }
            base.ReceiveEvent(message);
        }

        public void NotifyLoaded()
        {
            hasFinishedLoading = true;
            // Process any state message that arrived while the game scene loaded.
            Update();
            TryNotifyLoaded();
        }

        private void TryNotifyLoaded()
        {
            if (!hasFinishedLoading || !synchronizationComplete ||
                readyNotificationSent || string.IsNullOrEmpty(readyToken))
            {
                return;
            }

            JObject message = new JObject();
            message[TICKS_KEY] = TickCount;
            message[TYPE_KEY] = CLIENT_READY_EVENT;
            message[READY_TOKEN_KEY] = readyToken;
            if (SendEvent(client, message))
            {
                readyNotificationSent = true;
                Log("Notified server that loading finished");
            }
        }

        protected override void ProcessReceivedEvent(JObject message)
        {
            base.ProcessReceivedEvent(message);
            Log($"Received event: {message[TYPE_KEY]?.ToString() ?? "<null>"}");
            AddEventToHash(message);
        }

        public override void Start()
        {
            base.Start();
            Task.Run(ConnectAndListen);
        }

        private async Task ConnectAndListen()
        {
            try
            {
                if (IsStopped)
                    return;
                Task connection = client.ConnectAsync();
                if (connection == null)
                    throw new InvalidOperationException("Socket returned a null connection task.");
                Task completed = await Task.WhenAny(
                    connection, Task.Delay(connectionTimeout)).ConfigureAwait(false);
                if (completed != connection)
                {
                    client.Close();
                    _ = connection.ContinueWith(
                        task => _ = task.Exception,
                        CancellationToken.None,
                        TaskContinuationOptions.OnlyOnFaulted,
                        TaskScheduler.Default);
                    throw new ConnectionFailureException();
                }

                await connection.ConfigureAwait(false);
                if (!IsStopped)
                {
                    _ = Task.Delay(initialResponseTimeout, responseTimeoutSource.Token).ContinueWith(
                        _ => CheckInitialResponseTimeout(),
                        CancellationToken.None,
                        TaskContinuationOptions.ExecuteSynchronously |
                        TaskContinuationOptions.OnlyOnRanToCompletion,
                        TaskScheduler.Default);
                    if (!PerformCompatibilityHandshake())
                        return;
                    // Start once framing is established. The host drops keepalives
                    // at its frame reader, so they are harmless even while it is
                    // still preparing the checkpoint.
                    StartKeepAliveLoop();
                    StartListening(client, true);
                }
            }
            catch (Exception exception)
            {
                if (!IsStopped)
                {
                    string message = ProtocolCompatibility.IsCompatibilityFailure(exception.Message)
                        ? exception.Message
                        : exception.GetBaseException().Message;
                    ReportError(message);
                }
                client.Close();
            }
        }

        private bool PerformCompatibilityHandshake()
        {
            try
            {
                byte[] hello = ProtocolCompatibility.Encode(
                    ProtocolCompatibility.CreateClientHello(BuildFingerprint));
                if (hello.Length > MAX_HANDSHAKE_SIZE)
                    throw new InvalidDataException("Local compatibility handshake is too large.");
                SendDataWithLength(client, hello);

                if (!TryReadLength(client, out int responseLength))
                    throw new IOException("The host closed the connection before replying.");
                if (responseLength == 0)
                {
                    ReadErrorMessage(client);
                    return false;
                }

                ValidateFrameLength(responseLength, MAX_HANDSHAKE_SIZE,
                    "compatibility handshake");
                JObject response = ProtocolCompatibility.Decode(
                    ReadFramePayload(client, responseLength));
                ProtocolCompatibility.ValidateServerHello(response, BuildFingerprint);
                Log($"Compatibility handshake accepted " +
                    $"({ProtocolCompatibility.DescribeFingerprint(BuildFingerprint)})");
                return true;
            }
            catch (Exception exception)
            {
                throw new InvalidDataException(
                    ProtocolCompatibility.FailurePrefix + " Install the exact " +
                    $"same mod package on both computers. {exception.Message}", exception);
            }
        }

        protected override void MapTransferCompleted()
        {
            base.MapTransferCompleted();
            // Until the map lands, the host is legitimately silent while it
            // builds the checkpoint; initialResponseTimeout covers that window.
            Interlocked.Exchange(ref mapTransferComplete, 1);
        }

        protected override TimeSpan GetIdleReadTimeout(ISocketStream stream)
        {
            return Volatile.Read(ref mapTransferComplete) == 0
                ? Timeout.InfiniteTimeSpan
                : idleReadTimeout;
        }

        private void StartKeepAliveLoop()
        {
            Task.Run(async () =>
            {
                try
                {
                    while (!IsStopped && client.Connected)
                    {
                        await Task.Delay(KeepAliveInterval, keepAliveSource.Token)
                            .ConfigureAwait(false);
                        if (IsStopped || !client.Connected)
                            return;
                        if (!SendKeepAlive(client))
                            return;
                    }
                }
                catch (OperationCanceledException)
                {
                }
                catch (Exception exception)
                {
                    Log($"Keepalive loop stopped: {exception.Message}");
                }
            });
        }

        private void CompleteInitialResponse()
        {
            if (Interlocked.CompareExchange(ref initialResponseState, 1, 0) == 0)
            {
                responseTimeoutSource.Cancel();
            }
        }

        private void CheckInitialResponseTimeout()
        {
            if (!IsStopped &&
                Interlocked.CompareExchange(ref initialResponseState, -1, 0) == 0)
            {
                try
                {
                    ReportError("The host accepted the connection but did not begin sending a save.");
                }
                finally
                {
                    client.Close();
                }
            }
        }


        public override void Close()
        {
            base.Close();
            responseTimeoutSource.Cancel();
            keepAliveSource.Cancel();
            client.Close();
        }

        private void InvokeSessionRestartSafely()
        {
            Action? handlers = OnSessionRestart;
            if (handlers == null)
                return;
            foreach (Action handler in handlers.GetInvocationList())
            {
                try { handler(); }
                catch (Exception exception)
                {
                    Log($"Session-restart observer failed: {exception.Message}");
                }
            }
        }
    }
}
