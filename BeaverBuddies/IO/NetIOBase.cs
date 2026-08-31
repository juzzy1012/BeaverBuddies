using Newtonsoft.Json.Linq;
using System;
using System.Collections.Generic;
using System.Linq;
using BeaverBuddies.Events;
using TimberNet;
using BeaverBuddies.Steam;

namespace BeaverBuddies.IO
{
    public abstract class NetIOBase<T> : EventIO where T : TimberNetBase
    {

        public T NetBase { get; protected set; }
        public abstract bool RecordReplayedEvents { get; }
        public abstract bool ShouldSendHeartbeat { get; }
        public abstract UserEventBehavior UserEventBehavior { get; }
        public bool IsOutOfEvents => NetBase == null ? true : !NetBase.ShouldTick;
        public int TicksBehind => NetBase == null ? 0 : NetBase.TicksBehind;

        private SteamPacketListener steamPacketListener = null;

        public virtual void Close()
        {
            if (NetBase == null) return;
            NetBase.Close();
        }

        public void Update()
        {
            if (NetBase == null) return;
            NetBase.Update();
            steamPacketListener?.Update();
        }

        private static ReplayEvent ToEvent(JObject obj)
        {
            ReplayEvent replayEvent = JsonSettings.Deserialize<ReplayEvent>(obj.ToString());
            if (replayEvent == null)
                throw new InvalidOperationException(
                    "The received event type is unsupported or could not be deserialized.");
            return replayEvent;
        }

        public List<ReplayEvent> ReadEvents(int ticksSinceLoad)
        {
            if (NetBase == null) return new List<ReplayEvent>();
            try
            {
                return NetBase.ReadEvents(ticksSinceLoad)
                    .Select(ToEvent)
                    .ToList();
            }
            catch (Exception exception)
            {
                string reason = "A deterministic multiplayer event was invalid: " +
                    exception.GetBaseException().Message;
                Plugin.LogError(reason);
                // Dropping even one authoritative event guarantees divergence.
                // End the epoch so the reconnect/rehost path can recover it.
                NetBase.AbortProtocol(reason);
                return new List<ReplayEvent>();
            }
        }

        public virtual void WriteEvents(params ReplayEvent[] events)
        {
            if (NetBase == null) return;
            foreach (ReplayEvent e in events)
            {
                // TODO: It is silly to convert to JObject here, but not sure if there's
                // a better way to do it.
                NetBase.DoUserInitiatedEvent(JObject.Parse(JsonSettings.Serialize(e)));
            }
        }

        public bool HasEventsForTick(int tick)
        {
            if (NetBase == null) return false;
            return NetBase.HasEventsForTick(tick);
        }

        protected void TryRegisterSteamPacketReceiver(object receiver)
        {
            if (!(receiver is ISteamPacketReceiver)) return;
            if (steamPacketListener == null)
            {
                Plugin.Log("Creating SteamPacketListener");
                steamPacketListener = new SteamPacketListener();
            }
            ((ISteamPacketReceiver)receiver).RegisterSteamPacketListener(steamPacketListener);
        }
    }
}
