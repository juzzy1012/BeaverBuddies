using BeaverBuddies.IO;
using BeaverBuddies.Steam;
using BeaverBuddies.Util;
using Steamworks;
using System;
using System.IO;
using Timberborn.CoreUI;
using Timberborn.GameSaveRepositorySystem;
using Timberborn.GameSceneLoading;
using Timberborn.Localization;
using Timberborn.SingletonSystem;
using Timberborn.WebNavigation;
using TimberNet;
using System.Linq;
using Timberborn.SettlementNameSystem;
using System.Collections.Concurrent;
using System.Diagnostics;

namespace BeaverBuddies.Connect
{
    public class ClientConnectionService : IUpdatableSingleton
    {
        private const int InitialReconnectDelayMilliseconds = 250;
        private const int MaximumReconnectDelayMilliseconds = 2000;
        private static readonly TimeSpan ReconnectTimeout = TimeSpan.FromMinutes(2);
        private static readonly object ReconnectLock = new object();
        private static readonly ConcurrentQueue<PendingConnectionError> PendingErrors =
            new ConcurrentQueue<PendingConnectionError>();

        // These are static because Timberborn replaces scene singletons while a
        // save is loading. The reconnect target must survive that replacement.
        private static Func<ISocketStream> reconnectSocketFactory;
        private static bool reconnectActive;
        private static bool reconnectAttemptInProgress;
        private static bool reconnectDisconnectCurrent;
        private static long reconnectDeadlineTimestamp;
        private static long reconnectNextAttemptTimestamp;
        private static int reconnectAttempts;
        private static bool reconnectMapBudgetApplied;
        private static long nextConnectionGeneration;
        private static long activeConnectionGeneration;

        private sealed class PendingConnectionError
        {
            public long Generation;
            public string ReasonKey;
            public string Details;
        }

        private GameSceneLoader _gameSceneLoader;
        private GameSaveRepository _gameSaveRepository;
        private DialogBoxShower _dialogBoxShower;
        private UrlOpener _urlOpener;
        private ClientEventIO client;
        private Settings _settings;

        public ClientConnectionService(
            GameSceneLoader gameSceneLoader,
            GameSaveRepository gameSaveRepository,
            DialogBoxShower dialogBoxShower,
            UrlOpener urlOpener,
            Settings settings
        )
        {
            _gameSceneLoader = gameSceneLoader;
            _gameSaveRepository = gameSaveRepository;
            _dialogBoxShower = dialogBoxShower;
            _urlOpener = urlOpener;
            _settings = settings;
        }

        public bool TryToConnect(CSteamID friendID)
        {
            Func<ISocketStream> socketFactory = () => new SteamSocket(friendID);
            ISocketStream socket = socketFactory();
            long generation = PrepareManualConnection(socketFactory);
            return TryToConnect(socket, false, generation);
        }

        public bool TryToConnect(string address)
        {
            int port = _settings.DefaultPort.Value;
            Plugin.Log("Connecting to address: " + address);
            // Parse address and port
            if (TryParseHostAndPort(address, out string parsedAddress, out int? parsedPort))
            {
                address = parsedAddress;
            }
            else
            {
                ShowError("BeaverBuddies.JoinCoopGame.Error.InvalidFormat");
                return false;
            }

            // Set port if provided
            if (parsedPort.HasValue)
            {
                port = parsedPort.Value;
            }
            Plugin.Log($"Parsed address: {address}, port: {port}");


            string finalAddress = address;
            int finalPort = port;
            Func<ISocketStream> socketFactory = () => new TCPClientWrapper(finalAddress, finalPort);
            ISocketStream socket = socketFactory();
            long generation = PrepareManualConnection(socketFactory);
            return TryToConnect(socket, false, generation);
        }

        private static long PrepareManualConnection(Func<ISocketStream> socketFactory)
        {
            if (socketFactory == null)
            {
                throw new ArgumentNullException(nameof(socketFactory));
            }

            lock (ReconnectLock)
            {
                activeConnectionGeneration = ++nextConnectionGeneration;
                reconnectSocketFactory = socketFactory;
                reconnectActive = false;
                reconnectAttemptInProgress = false;
                reconnectDisconnectCurrent = false;
                reconnectAttempts = 0;
                reconnectMapBudgetApplied = false;
                return activeConnectionGeneration;
            }
        }

        public static void CancelPendingReconnect()
        {
            lock (ReconnectLock)
            {
                activeConnectionGeneration = ++nextConnectionGeneration;
                reconnectSocketFactory = null;
                reconnectActive = false;
                reconnectAttemptInProgress = false;
                reconnectDisconnectCurrent = false;
                reconnectAttempts = 0;
                reconnectMapBudgetApplied = false;
            }
            while (PendingErrors.TryDequeue(out _)) { }
        }

        private static long TimestampAfter(TimeSpan delay)
        {
            return Stopwatch.GetTimestamp() +
                (long)(delay.TotalSeconds * Stopwatch.Frequency);
        }

        private static void ScheduleReconnectLocked(bool failedAttempt)
        {
            if (failedAttempt)
            {
                reconnectAttempts = Math.Min(reconnectAttempts + 1, 16);
            }

            int exponent = Math.Min(reconnectAttempts, 3);
            int delayMilliseconds = Math.Min(
                MaximumReconnectDelayMilliseconds,
                InitialReconnectDelayMilliseconds * (1 << exponent));
            reconnectNextAttemptTimestamp = TimestampAfter(
                TimeSpan.FromMilliseconds(delayMilliseconds));
        }

        private static void RequestSessionReconnect(long generation, bool failedAttempt)
        {
            lock (ReconnectLock)
            {
                if (generation != activeConnectionGeneration)
                {
                    return;
                }
                if (reconnectSocketFactory == null)
                {
                    Plugin.LogError("A session reload was requested without a reconnect target");
                    return;
                }

                if (!reconnectActive)
                {
                    reconnectDeadlineTimestamp = TimestampAfter(ReconnectTimeout);
                    reconnectAttempts = 0;
                    reconnectMapBudgetApplied = false;
                    Plugin.Log("Session is reloading; reconnecting automatically");
                }
                reconnectActive = true;
                reconnectDisconnectCurrent = true;
                ScheduleReconnectLocked(failedAttempt);
            }
        }

        private static bool FinishSessionReconnect(long generation)
        {
            lock (ReconnectLock)
            {
                if (generation != activeConnectionGeneration)
                {
                    return false;
                }
                reconnectActive = false;
                reconnectAttemptInProgress = false;
                reconnectDisconnectCurrent = false;
                reconnectAttempts = 0;
                reconnectMapBudgetApplied = false;
                return true;
            }
        }

        private static void ExtendReconnectForMap(long generation, int mapLength)
        {
            // Steam's legacy reliable transport is deliberately throttled. Once a
            // valid map header arrives, base the deadline on the announced size so
            // a healthy large transfer is not mistaken for a failed reconnect.
            const double conservativeBytesPerSecond = 128 * 1024;
            double expectedSeconds = mapLength / conservativeBytesPerSecond;
            TimeSpan transferBudget = TimeSpan.FromSeconds(
                Math.Max(TimeSpan.FromMinutes(5).TotalSeconds,
                    expectedSeconds * 2 + 30));

            lock (ReconnectLock)
            {
                if (!reconnectActive || generation != activeConnectionGeneration ||
                    reconnectMapBudgetApplied)
                {
                    return;
                }

                // Apply a transfer budget only once for the whole coordinated
                // reconnect. Repeated header/drop attempts must not keep moving
                // the supposedly finite session deadline forever.
                reconnectMapBudgetApplied = true;

                long extendedDeadline = TimestampAfter(transferBudget);
                if (extendedDeadline > reconnectDeadlineTimestamp)
                {
                    reconnectDeadlineTimestamp = extendedDeadline;
                }
            }
        }

        private bool TryToConnect(ISocketStream socket, bool automatic, long generation)
        {
            if (socket == null)
            {
                throw new ArgumentNullException(nameof(socket));
            }

            Plugin.Log("Connecting client");
            bool isCurrent;
            lock (ReconnectLock)
            {
                isCurrent = generation == activeConnectionGeneration;
            }
            if (!isCurrent)
            {
                Plugin.Log("Discarding a connection superseded before it could start");
                socket.Close();
                return false;
            }

            ClientEventIO newClient = ClientEventIO.Create(socket,
                mapBytes => LoadMap(mapBytes, generation), error =>
            {
                if (ProtocolCompatibility.IsCompatibilityFailure(error))
                {
                    lock (ReconnectLock)
                    {
                        if (generation != activeConnectionGeneration)
                        {
                            return;
                        }
                        reconnectActive = false;
                        reconnectAttemptInProgress = false;
                        reconnectDisconnectCurrent = false;
                    }
                    PendingErrors.Enqueue(new PendingConnectionError
                    {
                        Generation = generation,
                        ReasonKey = "BeaverBuddies.JoinCoopGame.Error.CouldNotConnect",
                        Details = error,
                    });
                }
                else if (automatic || error == TimberNetBase.SESSION_RESTART_REQUIRED)
                {
                    RequestSessionReconnect(generation, automatic);
                }
                else
                {
                    PendingErrors.Enqueue(new PendingConnectionError
                    {
                        Generation = generation,
                        ReasonKey = "BeaverBuddies.JoinCoopGame.Error.CouldNotConnect",
                        Details = error,
                    });
                }
            }, () => RequestSessionReconnect(generation, false),
                reason => RequestSessionReconnect(generation, true),
                mapLength => ExtendReconnectForMap(generation, mapLength));

            if (newClient == null)
            {
                Plugin.Log("Client creation failed.");
                return false;
            }

            lock (ReconnectLock)
            {
                isCurrent = generation == activeConnectionGeneration;
            }
            if (!isCurrent)
            {
                Plugin.Log("Closing a connection superseded while it was starting");
                newClient.Close();
                return false;
            }

            client = newClient;
            EventIO.Set(client);
            return true;
        }

        /// <summary>
        /// Reconnects to the transport target used for the current multiplayer
        /// session. Unlike the normal join action, this never falls back to the
        /// configured TCP address when the session was joined through Steam.
        /// </summary>
        public void ReconnectToCurrentSessionOrShowFailureMessage()
        {
            bool hasReconnectTarget;
            lock (ReconnectLock)
            {
                hasReconnectTarget = reconnectSocketFactory != null;
                if (hasReconnectTarget)
                {
                    // Invalidate callbacks from the disconnected ClientEventIO,
                    // then hand recovery to the same finite retry loop used for
                    // coordinated reloads. The retained factory preserves whether
                    // this session was joined through Steam or TCP.
                    activeConnectionGeneration = ++nextConnectionGeneration;
                    reconnectActive = true;
                    reconnectAttemptInProgress = false;
                    reconnectDisconnectCurrent = true;
                    reconnectDeadlineTimestamp = TimestampAfter(ReconnectTimeout);
                    reconnectNextAttemptTimestamp = Stopwatch.GetTimestamp();
                    reconnectAttempts = 0;
                    reconnectMapBudgetApplied = false;
                }
            }

            if (!hasReconnectTarget)
            {
                Plugin.LogWarning("Cannot reconnect because no session target is available");
                ShowError("BeaverBuddies.JoinCoopGame.Error.CouldNotConnect",
                    "No previous multiplayer connection target is available.");
                return;
            }

            Plugin.Log("Retrying the current session target until the host finishes reloading");
        }

        public void ConnectOrShowFailureMessage()
        {
            ConnectOrShowFailureMessage(_settings.ClientConnectionAddress.Value);
        }

        public void ConnectOrShowFailureMessage(string address)
        {
            TryToConnect(address);
        }

        public void ShowConnectionMessage(bool success)
        {
            if (success)
            {
                _dialogBoxShower.Create()
                    .SetLocalizedMessage("BeaverBuddies.JoinCoopGame.Success")
                    .Show();
            }
            else
            {
                ShowError("BeaverBuddies.JoinCoopGame.ConnectionFailedMessage");
            }
        }

        private void ShowError(string reasonKey, string details = null)
        {
            string messageKey;
            if (reasonKey != null)
            {
                messageKey = "BeaverBuddies.JoinCoopGame.ConnectionFailedMessageWithError";
            }
            else
            {
                messageKey = "BeaverBuddies.JoinCoopGame.ConnectionFailedMessage";
            }

            ILoc _loc = _dialogBoxShower._loc;
            string reasonMessage = null;
            if (reasonKey != null)
            {
                reasonMessage = _loc.T(reasonKey);
            }

            if (details != null)
            {
                if (reasonMessage != null)
                {
                    reasonMessage += "\n";
                }
                else
                {
                    reasonMessage = "";
                }
                reasonMessage += "\"" + details + "\"";
            }

            var action = () =>
            {
                _urlOpener.OpenUrl(LinkHelper.TroubleshootingUrl);
            };

            string message = _loc.T(messageKey, reasonMessage);
            _dialogBoxShower.Create()
                .SetMessage(message)
                .SetConfirmButton(action)
                .SetDefaultCancelButton()
                .Show();
        }

        private void LoadMap(byte[] mapBytes, long generation)
        {
            if (!FinishSessionReconnect(generation))
            {
                Plugin.Log("Ignoring a map from a superseded connection attempt");
                return;
            }

            MapArchiveValidationResult validation =
                MapArchiveValidator.Validate(mapBytes);
            if (!validation.IsValid)
            {
                Plugin.LogError($"Received invalid map data ({mapBytes?.Length ?? 0} bytes); " +
                    $"{validation.Message} Aborting load instead of crashing.");
                ShowError(null);
                EventIO.Reset();
                client = null;
                return;
            }

            try
            {
                Plugin.Log("Loading map");
                string saveName = TimberNetBase.GetHashCode(mapBytes).ToString("X8");
                SaveReference saveRef = new SaveReference("Online Games",
                    new SettlementReference(saveName, _gameSaveRepository.DefaultSaveDirectory));
                using (Stream stream = _gameSaveRepository.CreateSaveSkippingNameValidation(saveRef))
                {
                    stream.Write(mapBytes);
                }

                // Only tear down the current scene after validation and durable
                // save staging have succeeded. Disk or permission failures must
                // leave the current scene intact.
                SingletonManager.Reset();

                // Set the RNG seed before loading the map. The server does the same.
                DeterminismService.InitGameStartState(mapBytes);
                _gameSceneLoader.StartSaveGame(saveRef);
            }
            catch (Exception exception)
            {
                Plugin.LogError($"Could not store or load the multiplayer save: {exception}");
                ShowError(null);
                EventIO.Reset();
                client = null;
            }
        }

        public void UpdateSingleton()
        {
            while (PendingErrors.TryDequeue(out PendingConnectionError error))
            {
                bool isCurrent;
                lock (ReconnectLock)
                {
                    isCurrent = error.Generation == activeConnectionGeneration;
                }
                if (!isCurrent)
                {
                    continue;
                }
                EventIO.Reset();
                client = null;
                ShowError(error.ReasonKey, error.Details);
            }

            // This instance owns a connection while joining from the menu. Once
            // the game scene loads, ReplayService updates the shared EventIO.
            client?.Update();

            Func<ISocketStream> socketFactory = null;
            long reconnectGeneration = 0;
            bool disconnectCurrent = false;
            bool timedOut = false;
            lock (ReconnectLock)
            {
                if (!reconnectActive || reconnectAttemptInProgress)
                {
                    return;
                }

                long now = Stopwatch.GetTimestamp();
                if (now >= reconnectDeadlineTimestamp)
                {
                    reconnectActive = false;
                    reconnectDisconnectCurrent = false;
                    timedOut = true;
                }
                else
                {
                    disconnectCurrent = reconnectDisconnectCurrent;
                    reconnectDisconnectCurrent = false;

                    if (now >= reconnectNextAttemptTimestamp && client == null)
                    {
                        socketFactory = reconnectSocketFactory;
                        reconnectAttemptInProgress = true;
                        reconnectGeneration = activeConnectionGeneration;
                    }
                }
            }

            if (disconnectCurrent)
            {
                EventIO.Reset();
                client = null;
            }

            if (timedOut)
            {
                EventIO.Reset();
                client = null;
                ShowError("BeaverBuddies.JoinCoopGame.Error.CouldNotConnect",
                    "The host did not finish reloading before the connection deadline.");
                return;
            }

            if (socketFactory == null)
            {
                return;
            }

            bool connected = false;
            ISocketStream socket = null;
            long attemptOwnerGeneration = reconnectGeneration;
            try
            {
                socket = socketFactory();
                long connectionGeneration;
                lock (ReconnectLock)
                {
                    // Do not let a delayed automatic attempt replace a newer
                    // manual connection or a target cleared during shutdown.
                    if (!reconnectActive || !reconnectAttemptInProgress ||
                        reconnectGeneration != activeConnectionGeneration ||
                        !ReferenceEquals(socketFactory, reconnectSocketFactory))
                    {
                        connectionGeneration = 0;
                    }
                    else
                    {
                        activeConnectionGeneration = ++nextConnectionGeneration;
                        connectionGeneration = activeConnectionGeneration;
                        attemptOwnerGeneration = connectionGeneration;
                    }
                }

                if (connectionGeneration == 0)
                {
                    Plugin.Log("Discarding a superseded automatic reconnect attempt");
                    socket.Close();
                    socket = null;
                }
                else
                {
                    connected = TryToConnect(socket, true, connectionGeneration);
                }
            }
            catch (Exception exception)
            {
                socket?.Close();
                Plugin.LogError($"Automatic reconnect failed: {exception}");
            }
            finally
            {
                lock (ReconnectLock)
                {
                    // A newer connection request owns the state now; a delayed
                    // completion from this attempt must not alter its retry loop.
                    if (attemptOwnerGeneration == activeConnectionGeneration)
                    {
                        reconnectAttemptInProgress = false;
                        if (!connected && reconnectActive)
                        {
                            ScheduleReconnectLocked(true);
                        }
                    }
                }
            }
        }

        /// <summary>
        /// Tries to parse a host:port or [IPv6]:port string.
        /// Supports IPv4, IPv6, and hostnames.
        /// Returns true if parsing succeeded.
        /// </summary>
        public static bool TryParseHostAndPort(
            string input,
            out string host,
            out int? port)
        {
            host = null;
            port = null;

            if (string.IsNullOrWhiteSpace(input))
                return false;

            // Uri requires a scheme, so we prepend a dummy one
            var uriString = input.Contains("://") ? input : "tcp://" + input;

            if (!Uri.TryCreate(uriString, UriKind.Absolute, out var uri))
            {
                if (!input.StartsWith("[") && input.Count(c => c == ':') >= 2)
                {
                    Plugin.Log("Attempting to wrap likely IPv6 address");
                    return TryParseHostAndPort($"[{input}]", out host, out port);
                }
                return false;
            }

            // Hostname or IP string (IPv6 brackets stripped)
            host = uri.Host;

            // Port: Uri.Port returns -1 if missing
            if (uri.Port != -1)
                port = uri.Port;

            return true;
        }

    }
}
