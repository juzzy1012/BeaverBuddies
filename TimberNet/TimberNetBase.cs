using Newtonsoft.Json.Linq;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace TimberNet
{
    // TODO: I should create a method here that attempts to operate on a steam,
    // and handles errors uniformly if it fails.
    // Pretty much any error means the session is over, but the game should show
    // the error rather than crashing.
    public abstract class TimberNetBase : IDisposable
    {
        public const int HEADER_SIZE = 4;
        public const string TICKS_KEY = "ticksSinceLoad";
        public const string TYPE_KEY = "type";
        public const string SET_STATE_EVENT = "SetState";
        public const string HEARTBEAT_EVENT = "Heartbeat";
        public const string CLIENT_READY_EVENT = "ClientReady";
        public const string SYNC_COMPLETE_EVENT = "SyncComplete";
        public const string SESSION_RESTART_EVENT = "SessionRestart";
        public const string SESSION_RESTART_REQUIRED = "BeaverBuddies.SessionRestartRequired";
        /// <summary>
        /// Transport liveness probe sent in both directions. It is consumed by
        /// the frame reader and never reaches the hash or the event stream, so
        /// it cannot perturb determinism the way a game-level event would.
        /// </summary>
        public const string KEEPALIVE_EVENT = "KeepAlive";
        public const string READY_TOKEN_KEY = "readyToken";
        public const int MAX_BUFFER_SIZE = 8192 * 4; // 32K
        public const int MAX_EVENT_SIZE = 8 * 1024 * 1024;
        public const int MAX_MAP_SIZE = 512 * 1024 * 1024;
        public const int MAX_ERROR_SIZE = 64 * 1024;
        public const int MAX_HANDSHAKE_SIZE = 16 * 1024;
        public const int MAX_PENDING_RECEIVED_EVENTS = 4096;
        public const int MAX_EVENTS_PER_UPDATE = 1024;

        /// <summary>
        /// How often each side announces that it is still alive. The receiving
        /// side's idle deadline is a multiple of this, so a few dropped or
        /// delayed probes never end a healthy session.
        /// </summary>
        public static readonly TimeSpan KeepAliveInterval = TimeSpan.FromSeconds(5);

        /// <summary>
        /// How long a bulk transfer may wait for the transport's outbound queue
        /// to drain before the peer is considered stalled.
        /// </summary>
        public static readonly TimeSpan WriteCapacityTimeout = TimeSpan.FromSeconds(60);

        public delegate void MessageReceived(string message);
        public delegate void MapReceived(byte[] mapBytes);
        public delegate void MapTransferStarted(int mapLength);

        public event MessageReceived? OnLog;
        public event MessageReceived? OnError;
        public event MessageReceived? OnDisconnected;
        public event MapReceived? OnMapReceived;
        public event MapTransferStarted? OnMapTransferStarted;

        private sealed class ReceivedEvent
        {
            public ReceivedEvent(ISocketStream source, JObject message)
            {
                Source = source;
                Message = message;
            }

            public ISocketStream Source { get; }
            public JObject Message { get; }
        }

        private readonly ConcurrentQueue<ReceivedEvent> receivedEventQueue =
            new ConcurrentQueue<ReceivedEvent>();
        private readonly ConcurrentQueue<string> logQueue = new ConcurrentQueue<string>();
        private byte[]? mapBytes = null;

        private int stopped;
        private int started;
        private int disconnectReported;
        private int pendingReceivedEvents;
        private int hash = 17;
        private readonly object hashLock = new object();
        private readonly TimeSpan minimumFrameReadTimeout;
        public string BuildFingerprint { get; }
        public bool IsStopped => Volatile.Read(ref stopped) != 0;

        public int Hash => Volatile.Read(ref hash);

        public int TickCount { get; private set; }

        public int TicksBehind
        {
            get
            {
                if (receivedEvents.Count == 0)
                    return 0;
                return Math.Max(0, GetTick(receivedEvents.Last()) - TickCount);
            }
        }

        public bool Started => Volatile.Read(ref started) != 0;

        public virtual bool ShouldTick => Started && !IsStopped;

        protected List<JObject> receivedEvents = new List<JObject>();

        public virtual void Close()
        {
            Interlocked.Exchange(ref stopped, 1);
        }

        public int PendingEventCount
        {
            get
            {
                Update();
                return receivedEvents.Count;
            }
        }

        public void Dispose()
        {
            Close();
        }

        public void AbortProtocol(string reason)
        {
            if (string.IsNullOrWhiteSpace(reason))
                reason = "The peer violated the multiplayer protocol.";
            ReportDisconnected(reason);
            Close();
        }

        public TimberNetBase(
            TimeSpan? minimumFrameReadTimeout = null,
            string? buildFingerprint = null)
        {
            this.minimumFrameReadTimeout =
                minimumFrameReadTimeout ?? TimeSpan.FromSeconds(30);
            if (this.minimumFrameReadTimeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(minimumFrameReadTimeout));
            BuildFingerprint = ProtocolCompatibility.ResolveBuildFingerprint(buildFingerprint);
            Log("Started");
        }

        protected void Log(string message)
        {
            Log(message, TickCount, Hash);
        }

        protected void Log(string message, int ticks, int hash)
        {
            InvokeSafely(OnLog,
                $"T{ticks.ToString("D4")} [{hash.ToString("X8")}] : {message}");
            //logQueue.Enqueue($"T{ticks.ToString("D4")} [{hash.ToString("X8")}] : {message}");
        }

        protected void ReportError(string message)
        {
            InvokeSafely(OnError, message);
        }

        private void ReportDisconnected(string message)
        {
            if (Interlocked.CompareExchange(ref disconnectReported, 1, 0) == 0)
                InvokeSafely(OnDisconnected, message);
        }

        public virtual void Start()
        {
            if (IsStopped)
                throw new ObjectDisposedException(GetType().Name,
                    "A closed network session cannot be restarted.");
            if (Interlocked.CompareExchange(ref started, 1, 0) != 0)
                throw new InvalidOperationException("The network session has already been started.");
        }

        public static int GetTick(JObject message)
        {
            if (message == null)
                throw new ArgumentNullException(nameof(message));
            JToken? token = message[TICKS_KEY];
            if (token == null || token.Type != JTokenType.Integer)
                throw new InvalidDataException(
                    $"Message must contain an integer {TICKS_KEY} value.");
            long tick = token.Value<long>();
            if (tick < 0 || tick > int.MaxValue)
                throw new InvalidDataException(
                    $"Message {TICKS_KEY} value is outside the supported range.");
            return (int)tick;
        }

        public static string GetType(JObject message)
        {
            if (message == null)
                throw new ArgumentNullException(nameof(message));
            JToken? token = message[TYPE_KEY];
            if (token == null || token.Type != JTokenType.String)
                throw new InvalidDataException("Message must contain a string type value.");
            string? type = token.Value<string>();
            if (string.IsNullOrWhiteSpace(type) || type.Length > 256)
                throw new InvalidDataException("Message type must contain 1-256 non-whitespace characters.");
            return type;
        }

        protected void InsertInScript(JObject message, List<JObject> script)
        {
            int tick = GetTick(message);
            int index = script.FindIndex(m => GetTick(m) > tick);

            if (index == -1)
                script.Add(message);
            else
                script.Insert(index, message);
        }

        public static List<T> PopEventsForTick<T>(int tick, List<T> events, Func<T, int> getTick)
        {
            if (events == null)
                throw new ArgumentNullException(nameof(events));
            if (getTick == null)
                throw new ArgumentNullException(nameof(getTick));

            int count = 0;
            while (count < events.Count)
            {
                T message = events[count];
                int delay = getTick(message);
                if (delay > tick)
                    break;
                count++;
            }
            if (count == 0)
                return new List<T>();
            List<T> result = events.GetRange(0, count);
            events.RemoveRange(0, count);
            return result;
        }

        private List<JObject> PopEventsToProcess(List<JObject> events)
        {
            if (events.Count == 0) return new List<JObject>();
            JObject firstEvent = events[0];
            int firstEventTick = GetTick(firstEvent);
            if (firstEventTick < TickCount)
                Log($"Warning: late event {GetType(firstEvent)}: {firstEventTick} < {TickCount}");

            return PopEventsForTick(TickCount, events, GetTick);
        }

        /**
         * Process an event that the user initiated.
         */
        public virtual void DoUserInitiatedEvent(JObject message)
        {
            AddEventToHash(message);
        }

        /**
        * Process a validated event from a peer that is ready to happen on
        * the Update() thread.
        */
        protected virtual void ProcessReceivedEvent(JObject message)
        {
        }

        protected void AddEventToHash(JObject message)
        {
            lock (hashLock)
            {
                if (GetType(message) == SET_STATE_EVENT)
                {
                    JToken? hashToken = message["hash"];
                    if (hashToken == null || hashToken.Type != JTokenType.Integer)
                        throw new InvalidDataException("SetState must contain an integer hash.");
                    long newHash = hashToken.Value<long>();
                    if (newHash < int.MinValue || newHash > int.MaxValue)
                        throw new InvalidDataException("SetState hash is outside the supported range.");
                    Volatile.Write(ref hash, (int)newHash);
                }
                else
                {
                    AddToHash(message.ToString());
                }
            }
            Log($"Event: {GetType(message)}");
        }

        private static void WriteLengthPrefix(byte[] buffer, int offset, int length)
        {
            byte[] prefix = BitConverter.GetBytes(length);
            if (BitConverter.IsLittleEndian)
                Array.Reverse(prefix);
            Array.Copy(prefix, 0, buffer, offset, HEADER_SIZE);
        }

        protected void SendLength(ISocketStream stream, int length)
        {
            if (stream == null)
                throw new ArgumentNullException(nameof(stream));
            if (length < 0)
                throw new ArgumentOutOfRangeException(nameof(length));
            byte[] buffer = new byte[HEADER_SIZE];
            WriteLengthPrefix(buffer, 0, length);
            stream.Write(buffer, 0, buffer.Length);
        }

        protected void SendDataWithLength(ISocketStream stream, byte[] data)
        {
            if (data == null)
                throw new ArgumentNullException(nameof(data));
            if (stream == null)
                throw new ArgumentNullException(nameof(stream));

            int chunkSize = stream.MaxChunkSize;
            int bytesPerSecond = stream.MaxBytesPerSecond;
            if (chunkSize <= 0 || bytesPerSecond <= 0)
                throw new InvalidOperationException("Socket stream has invalid transfer limits.");

            // A length-prefixed message is one atomic frame. Multiple client
            // setup and gameplay tasks may write to the same stream.
            lock (stream)
            {
                // On a packet transport every Write is a separate datagram, so
                // sending the prefix on its own doubles the packet count for the
                // per-tick traffic that dominates a session. Framing on the wire
                // is unchanged; the reader still sees prefix-then-payload.
                if (data.Length <= chunkSize - HEADER_SIZE)
                {
                    byte[] frame = new byte[HEADER_SIZE + data.Length];
                    WriteLengthPrefix(frame, 0, data.Length);
                    Array.Copy(data, 0, frame, HEADER_SIZE, data.Length);
                    stream.Write(frame, 0, frame.Length);
                    return;
                }

                SendLength(stream, data.Length);
                SendChunked(stream, data, chunkSize, bytesPerSecond);
            }
        }

        private static void SendChunked(
            ISocketStream stream, byte[] data, int chunkSize, int bytesPerSecond)
        {
            bool useBackpressure = stream.SupportsWriteBackpressure;
            // Pace against elapsed wall clock rather than sleeping after every
            // chunk. Thread.Sleep rounds up to the OS timer granularity (~15ms on
            // Windows), which throttles a transfer far below the requested rate
            // once the per-chunk interval falls under that granularity.
            long startTimestamp = Stopwatch.GetTimestamp();
            long bytesSent = 0;

            for (int i = 0; i < data.Length; i += chunkSize)
            {
                if (i != 0)
                {
                    if (useBackpressure)
                    {
                        if (!stream.WaitForWriteCapacity(WriteCapacityTimeout))
                        {
                            throw new IOException(
                                "The peer's outbound queue did not drain before the transfer deadline.");
                        }
                    }
                    else
                    {
                        PaceTransfer(startTimestamp, bytesSent, bytesPerSecond);
                    }
                }
                int length = Math.Min(chunkSize, data.Length - i);
                stream.Write(data, i, length);
                bytesSent += length;
            }
        }

        private static void PaceTransfer(
            long startTimestamp, long bytesSent, int bytesPerSecond)
        {
            if (bytesPerSecond == int.MaxValue)
                return;

            double expectedSeconds = bytesSent / (double)bytesPerSecond;
            double elapsedSeconds =
                (Stopwatch.GetTimestamp() - startTimestamp) / (double)Stopwatch.Frequency;
            double aheadMilliseconds = (expectedSeconds - elapsedSeconds) * 1000.0;
            if (aheadMilliseconds >= 1.0)
                Thread.Sleep((int)Math.Min(aheadMilliseconds, int.MaxValue));
        }

        protected bool SendEvent(ISocketStream client, JObject message)
        {
            try
            {
                if (client == null)
                    throw new ArgumentNullException(nameof(client));
                Log($"Sending: {GetType(message)} for tick {GetTick(message)}");
                byte[] buffer = MessageToBuffer(message);
                if (buffer.Length > MAX_EVENT_SIZE)
                {
                    throw new InvalidDataException(
                        $"Event frame is {buffer.Length} bytes; maximum is {MAX_EVENT_SIZE}.");
                }
                SendDataWithLength(client, buffer);
                return true;
            }
            catch (Exception e)
            {
                Log($"Error sending event: {e.Message}");
                // Reliable transports either deliver the complete ordered frame or
                // the session is no longer safe to continue. Leaving the peer in
                // the client list after a failed write creates a silent desync.
                client.Close();
                return false;
            }
        }

        /// <summary>
        /// How long this peer may stay silent between frames before the reader
        /// treats the connection as dead. Both sides send
        /// <see cref="KEEPALIVE_EVENT"/> on a timer, so silence past this
        /// deadline means the peer is genuinely gone rather than merely idle.
        /// Returns <see cref="Timeout.InfiniteTimeSpan"/> to wait forever.
        /// </summary>
        protected virtual TimeSpan GetIdleReadTimeout(ISocketStream stream) =>
            Timeout.InfiniteTimeSpan;

        protected bool TryReadLength(ISocketStream stream, out int length)
        {
            byte[] headerBuffer;
            try
            {
                headerBuffer = ReadWithDeadline(stream, GetIdleReadTimeout(stream),
                    () => stream.ReadUntilComplete(HEADER_SIZE));
            }
            catch
            {
                length = 0;
                return false;
            }
            if (BitConverter.IsLittleEndian)
                Array.Reverse(headerBuffer);

            length = BitConverter.ToInt32(headerBuffer, 0);
            return true;
        }

        protected void StartListening(ISocketStream client, bool isClient)
        {
            if (client == null)
                throw new ArgumentNullException(nameof(client));
            int messageCount = 0;
            bool terminalMessageHandled = false;
            string disconnectReason = "Connection closed.";
            try
            {
                while (client.Connected && !IsStopped)
                {
                    if (!TryReadLength(client, out int messageLength))
                    {
                        disconnectReason = "Connection closed while reading a frame header.";
                        break;
                    }

                    // The first server-to-client frame is always the save file,
                    // except for a zero-length retry/error sentinel.
                    if (messageCount == 0 && isClient)
                    {
                        if (messageLength == 0)
                        {
                            ReadErrorMessage(client);
                            terminalMessageHandled = true;
                            return;
                        }
                        ValidateFrameLength(messageLength, MAX_MAP_SIZE, "map");
                        ReportMapTransferStarted(messageLength);
                        ReceiveFile(client, messageLength);
                        MapTransferCompleted();
                        messageCount++;
                        continue;
                    }

                    ValidateFrameLength(messageLength, MAX_EVENT_SIZE, "event");
                    byte[] buffer = ReadFramePayload(client, messageLength);
                    string message = BufferToStringMessage(buffer);
                    JObject parsed = JObject.Parse(message);
                    // Validate the common envelope before an authoritative message
                    // can enter the main-thread queue.
                    string parsedType = GetType(parsed);
                    _ = GetTick(parsed);
                    if (parsedType == KEEPALIVE_EVENT)
                    {
                        // Liveness only. Reading the frame already refreshed the
                        // idle deadline; letting it go further would add
                        // wall-clock-driven entries to the deterministic stream.
                        messageCount++;
                        continue;
                    }
                    if (Interlocked.Increment(ref pendingReceivedEvents) >
                        MAX_PENDING_RECEIVED_EVENTS)
                    {
                        Interlocked.Decrement(ref pendingReceivedEvents);
                        throw new InvalidDataException(
                            $"Peer exceeded the {MAX_PENDING_RECEIVED_EVENTS}-event receive backlog limit.");
                    }
                    receivedEventQueue.Enqueue(new ReceivedEvent(client, parsed));
                    messageCount++;
                }
            }
            catch (Exception exception)
            {
                disconnectReason = exception.Message;
                Log($"Connection listener stopped: {exception}");
            }
            finally
            {
                client.Close();
                if (isClient && !IsStopped && !terminalMessageHandled)
                {
                    ReportDisconnected(disconnectReason);
                }
            }
        }

        protected virtual void MapTransferCompleted()
        {
        }

        protected byte[] ReadFramePayload(ISocketStream stream, int length)
        {
            return ReadWithDeadline(stream, CalculateFrameReadTimeout(stream, length),
                () => stream.ReadUntilComplete(length));
        }

        /// <summary>
        /// Runs a blocking read under a watchdog. Sockets here have no native
        /// read timeout, so the deadline is enforced by closing the stream, which
        /// wakes the blocked reader and makes it throw.
        /// </summary>
        private static byte[] ReadWithDeadline(
            ISocketStream stream, TimeSpan timeout, Func<byte[]> read)
        {
            if (timeout == Timeout.InfiniteTimeSpan)
                return read();

            using (var timeoutSource = new CancellationTokenSource())
            {
                int completed = 0;
                _ = Task.Delay(timeout, timeoutSource.Token).ContinueWith(
                    _ =>
                    {
                        if (Interlocked.CompareExchange(ref completed, 1, 0) == 0)
                            stream.Close();
                    },
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously |
                        TaskContinuationOptions.OnlyOnRanToCompletion,
                    TaskScheduler.Default);
                try
                {
                    return read();
                }
                finally
                {
                    Interlocked.Exchange(ref completed, 1);
                    timeoutSource.Cancel();
                }
            }
        }

        /// <summary>
        /// Sends a liveness probe. It bypasses the hash and the event stream, so
        /// it is safe to send on a wall-clock timer that peers cannot agree on.
        /// </summary>
        protected bool SendKeepAlive(ISocketStream stream)
        {
            return SendEvent(stream, new JObject
            {
                [TICKS_KEY] = TickCount,
                [TYPE_KEY] = KEEPALIVE_EVENT,
            });
        }

        private TimeSpan CalculateFrameReadTimeout(ISocketStream stream, int length)
        {
            double expectedSeconds = stream.MaxBytesPerSecond == int.MaxValue
                ? 0
                : length / (double)stream.MaxBytesPerSecond;
            double seconds = Math.Max(minimumFrameReadTimeout.TotalSeconds,
                expectedSeconds * 2);
            return TimeSpan.FromSeconds(Math.Min(seconds, TimeSpan.FromHours(2).TotalSeconds));
        }

        private void ReportMapTransferStarted(int mapLength)
        {
            InvokeSafely(OnMapTransferStarted, mapLength);
        }

        protected static void ValidateFrameLength(int length, int maximum, string frameType)
        {
            if (length <= 0 || length > maximum)
            {
                throw new InvalidDataException(
                    $"Invalid {frameType} frame length {length}; expected 1-{maximum} bytes.");
            }
        }

        protected byte[] MessageToBuffer(JObject message)
        {
            if (message == null)
                throw new ArgumentNullException(nameof(message));
            string json = message.ToString(Newtonsoft.Json.Formatting.None);
            return MessageToBuffer(json);
        }

        protected byte[] MessageToBuffer(string message)
        {
            return CompressionUtils.Compress(message);
        }

        protected string BufferToStringMessage(byte[] buffer)
        {
            return CompressionUtils.Decompress(buffer);
        }

        protected void ReadErrorMessage(ISocketStream stream)
        {
            if (TryReadLength(stream, out int length))
            {
                ValidateFrameLength(length, MAX_ERROR_SIZE, "error");
                byte[] bytes = ReadFramePayload(stream, length);
                string message = CompressionUtils.Decompress(bytes, MAX_ERROR_SIZE);
                // Publish terminal errors only after the transport is observably
                // closed. Otherwise an error subscriber can immediately inspect
                // a connection that is still live until the listener's finally
                // block runs on the next instruction.
                stream.Close();
                ReportError(message);
                return;
            }
            throw new IOException("Connection closed while reading an error response.");
        }

        public static int CombineHash(int h1, int h2)
        {
            return unchecked(h1 * 31 + h2);
        }

        private void AddToHash(string str)
        {
            AddToHash(Encoding.UTF8.GetBytes(str));
        }

        private void AddToHash(byte[] bytes)
        {
            Volatile.Write(ref hash, CombineHash(hash, GetHashCode(bytes)));
        }

        public static int GetHashCode(byte[] bytes)
        {
            if (bytes == null)
                throw new ArgumentNullException(nameof(bytes));
            int code = 0;
            foreach (byte b in bytes)
            {
                code = CombineHash(code, b);
            }
            return code;
        }

        protected void AddFileToHash(byte[] bytes)
        {
            lock (hashLock)
            {
                AddToHash(bytes);
            }
        }

        private void ReceiveFile(ISocketStream stream, int messageLength)
        {
            byte[] mapBytes = ReadFramePayload(stream, messageLength);
            AddFileToHash(mapBytes);
            Log($"Received map with length {mapBytes.Length} and Hash: {GetHashCode(mapBytes).ToString("X8")}");
            Volatile.Write(ref this.mapBytes, mapBytes);
        }

        private void ProcessReceivedEventsQueue()
        {
            int processed = 0;
            while (processed < MAX_EVENTS_PER_UPDATE &&
                receivedEventQueue.TryDequeue(out ReceivedEvent? received))
            {
                Interlocked.Decrement(ref pendingReceivedEvents);
                try
                {
                    ReceiveEvent(received.Source, received.Message);
                }
                catch (Exception e)
                {
                    Log($"Error receiving event: {e.Message}");
                    // A deterministic message cannot be skipped safely. Fail the
                    // offending connection instead of allowing a silent desync.
                    received.Source.Close();
                }
                processed++;
            }
        }

        /**
         * Called when an event is received from a connected Net
         * and ready to be added to the queue for processing.
         */
        protected virtual void ReceiveEvent(JObject message)
        {
            InsertInScript(message, receivedEvents);
        }

        protected virtual void ReceiveEvent(ISocketStream source, JObject message)
        {
            ReceiveEvent(message);
        }

        private void ProcessLogs()
        {
            while (logQueue.TryDequeue(out string? log))
            {
                InvokeSafely(OnLog, log);
            }
        }

        private void ProcessReceivedMap()
        {
            byte[]? receivedMap = Interlocked.Exchange(ref mapBytes, null);
            if (receivedMap == null) return;
            InvokeSafely(OnMapReceived, receivedMap);
        }

        /**
         * Updates, processing queued logs, maps and events.
         */
        public void Update()
        {
            ProcessLogs();
            if (!Started) return;
            ProcessReceivedMap();
            ProcessReceivedEventsQueue();

        }

        private List<JObject> FilterEvents(List<JObject> events)
        {
            return events.Where(ShouldReadEvent).ToList();
        }

        private bool ShouldReadEvent(JObject message)
        { 
            string type = GetType(message);
            return !(type == SET_STATE_EVENT || type == HEARTBEAT_EVENT ||
                type == CLIENT_READY_EVENT || type == SYNC_COMPLETE_EVENT ||
                type == SESSION_RESTART_EVENT);
        }

        /**
         * Reads received events that should be processed by the game
         * and deletes and returns.
         * Will call update before processing events.
         */
        public virtual List<JObject> ReadEvents(int ticksSinceLoad)
        {
            //if (ticksSinceLoad != TickCount) Log($"Setting ticks from {TickCount} to {ticksSinceLoad}");
            TickCount = ticksSinceLoad;
            Update();
            List<JObject> toProcess = PopEventsToProcess(receivedEvents);
            toProcess.ForEach(e => ProcessReceivedEvent(e));
            return FilterEvents(toProcess);
        }

        public bool HasEventsForTick(int tickSinceLoad)
        {
            Update();
            return receivedEvents.Any(e => GetTick(e) == tickSinceLoad);
        }

        private static void InvokeSafely(MessageReceived? handlers, string value)
        {
            if (handlers == null)
                return;
            foreach (MessageReceived handler in handlers.GetInvocationList())
            {
                try { handler(value); } catch { }
            }
        }

        private static void InvokeSafely(MapReceived? handlers, byte[] value)
        {
            if (handlers == null)
                return;
            foreach (MapReceived handler in handlers.GetInvocationList())
            {
                try { handler(value); } catch { }
            }
        }

        private static void InvokeSafely(MapTransferStarted? handlers, int value)
        {
            if (handlers == null)
                return;
            foreach (MapTransferStarted handler in handlers.GetInvocationList())
            {
                try { handler(value); } catch { }
            }
        }
    }
}
