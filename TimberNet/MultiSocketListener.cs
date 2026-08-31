using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace TimberNet
{
    public class MultiSocketListener : ISocketListener
    {
        private const int RuntimeFailureRetryMilliseconds = 100;
        private const int Created = 0;
        private const int Started = 1;
        private const int Stopped = 2;

        private readonly List<ISocketListener> listeners = new List<ISocketListener>();
        private readonly List<ISocketListener> activeListeners = new List<ISocketListener>();
        private readonly List<Exception> startFailures = new List<Exception>();
        private readonly List<Task> acceptWorkers = new List<Task>();
        private readonly object lifecycleLock = new object();

        private readonly ConcurrentQueue<ISocketStream> accepted =
            new ConcurrentQueue<ISocketStream>();
        private readonly SemaphoreSlim acceptedSignal = new SemaphoreSlim(0);
        private readonly CancellationTokenSource stopSource = new CancellationTokenSource();

        private int lifecycleState;
        private bool acceptWorkersStarted;

        public IEnumerable<ISocketListener> Listeners
        {
            get
            {
                lock (lifecycleLock)
                {
                    return listeners.ToArray();
                }
            }
        }

        public IEnumerable<Exception> StartFailures
        {
            get
            {
                lock (lifecycleLock)
                {
                    return startFailures.ToArray();
                }
            }
        }

        public MultiSocketListener(params ISocketListener[] listeners)
        {
            if (listeners == null)
                throw new ArgumentNullException(nameof(listeners));
            if (listeners.Any(listener => listener == null))
                throw new ArgumentException("Listeners cannot contain null.", nameof(listeners));

            this.listeners.AddRange(listeners);
        }

        public ISocketStream AcceptClient()
        {
            EnsureAcceptWorkersStarted();

            while (true)
            {
                acceptedSignal.Wait(stopSource.Token);
                if (!accepted.TryDequeue(out ISocketStream? socket) || socket == null)
                    continue;

                lock (lifecycleLock)
                {
                    if (lifecycleState != Stopped)
                        return socket;
                }

                SafeClose(socket);
                throw new OperationCanceledException(stopSource.Token);
            }
        }

        private void EnsureAcceptWorkersStarted()
        {
            lock (lifecycleLock)
            {
                if (lifecycleState == Stopped)
                    throw new OperationCanceledException(stopSource.Token);
                if (lifecycleState != Started)
                    throw new InvalidOperationException("Listener must be started before accepting clients.");
                if (acceptWorkersStarted)
                    return;

                acceptWorkersStarted = true;
                foreach (ISocketListener listener in activeListeners)
                {
                    acceptWorkers.Add(Task.Run(() => AcceptLoop(listener)));
                }
            }
        }

        private void AcceptLoop(ISocketListener listener)
        {
            while (!stopSource.IsCancellationRequested)
            {
                ISocketStream? socket;
                try
                {
                    socket = listener.AcceptClient();
                }
                catch when (stopSource.IsCancellationRequested)
                {
                    return;
                }
                catch
                {
                    // Do not spin if a child listener experiences a persistent
                    // runtime failure. The healthy transports remain available.
                    if (stopSource.Token.WaitHandle.WaitOne(
                        RuntimeFailureRetryMilliseconds))
                    {
                        return;
                    }
                    continue;
                }

                if (socket == null)
                {
                    if (stopSource.Token.WaitHandle.WaitOne(
                        RuntimeFailureRetryMilliseconds))
                    {
                        return;
                    }
                    continue;
                }

                bool closeSocket;
                lock (lifecycleLock)
                {
                    closeSocket = lifecycleState == Stopped;
                    if (!closeSocket)
                    {
                        accepted.Enqueue(socket);
                        acceptedSignal.Release();
                    }
                }

                if (closeSocket)
                {
                    SafeClose(socket);
                    return;
                }
            }
        }

        public void Start()
        {
            lock (lifecycleLock)
            {
                if (lifecycleState == Stopped)
                    throw new InvalidOperationException("Listener has already been stopped.");
                if (lifecycleState == Started)
                    return;

                startFailures.Clear();
                foreach (ISocketListener listener in listeners)
                {
                    try
                    {
                        listener.Start();
                        activeListeners.Add(listener);
                    }
                    catch (Exception exception)
                    {
                        startFailures.Add(exception);
                        try
                        {
                            listener.Stop();
                        }
                        catch
                        {
                            // Preserve the start failure while still attempting all
                            // remaining transports.
                        }
                    }
                }

                if (activeListeners.Count == 0)
                {
                    throw new AggregateException(
                        "None of the configured transports could start.", startFailures);
                }

                lifecycleState = Started;
            }
        }

        public void Stop()
        {
            List<ISocketListener> snapshot;
            lock (lifecycleLock)
            {
                if (lifecycleState == Stopped)
                    return;

                lifecycleState = Stopped;
                snapshot = new List<ISocketListener>(activeListeners);
                activeListeners.Clear();
            }

            stopSource.Cancel();
            foreach (ISocketListener listener in snapshot)
            {
                try
                {
                    listener.Stop();
                }
                catch
                {
                    // Continue stopping the other transport. A broken Steam
                    // listener must not leave the TCP accept thread alive.
                }
            }

            while (accepted.TryDequeue(out ISocketStream? socket))
            {
                if (socket != null)
                    SafeClose(socket);
            }
        }

        public T? GetListener<T>() where T : class
        {
            lock (lifecycleLock)
            {
                return activeListeners.OfType<T>().FirstOrDefault();
            }
        }

        private static void SafeClose(ISocketStream socket)
        {
            try
            {
                socket.Close();
            }
            catch
            {
            }
        }
    }
}
