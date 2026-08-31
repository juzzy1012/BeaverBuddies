using System;
using System.Collections.Concurrent;
using System.Threading;

namespace TimberNet
{
    public class ConcurrentQueueWithWait<T>
    {
        private readonly ConcurrentQueue<T> queue = new ConcurrentQueue<T>();
        private readonly SemaphoreSlim available = new SemaphoreSlim(0);

        public int Count => queue.Count;

        public void Enqueue(T item)
        {
            queue.Enqueue(item);
            available.Release();
        }

        public bool WaitAndTryDequeue(out T item,
            CancellationToken cancellationToken = default)
        {
            available.Wait(cancellationToken);
            return DequeueReservedItem(out item);
        }

        public bool TryDequeue(out T item)
        {
            if (!available.Wait(0))
            {
                item = default!;
                return false;
            }
            return DequeueReservedItem(out item);
        }

        private bool DequeueReservedItem(out T item)
        {
            if (queue.TryDequeue(out item!))
                return true;

            // Every enqueue publishes to the queue before releasing exactly one
            // semaphore permit. Reaching this point would mean that invariant was
            // broken inside this class, rather than an ordinary empty-queue race.
            throw new InvalidOperationException(
                "A queue availability permit existed without a queued item.");
        }
    }
}
