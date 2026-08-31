using Steamworks;
using System;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Text;
using TimberNet;

namespace BeaverBuddies.Steam
{
    public class SteamPacketListener
    {
        private const uint MaximumNativePacketBytes = 1024 * 1024;
        private const int MaximumPacketsPerUpdate = 1024;
        private const long MaximumBytesPerUpdate = 4L * 1024 * 1024;
        private Dictionary<CSteamID, SteamSocket> sockets = new Dictionary<CSteamID, SteamSocket>();
        private readonly object socketsLock = new object();

        public bool TryRegisterSocket(SteamSocket socket)
        {
            lock (socketsLock)
            {
                if (sockets.TryGetValue(socket.friendID, out SteamSocket existing) &&
                    existing.Connected)
                {
                    return ReferenceEquals(existing, socket);
                }
                sockets[socket.friendID] = socket;
                return true;
            }
        }

        public bool HasConnectedSocket(CSteamID remoteSteamID)
        {
            lock (socketsLock)
            {
                return sockets.TryGetValue(remoteSteamID, out SteamSocket socket) &&
                    socket.Connected;
            }
        }

        public void UnregisterSocket(SteamSocket socket)
        {
            lock (socketsLock)
            {
                if (sockets.TryGetValue(socket.friendID, out SteamSocket registered) &&
                    ReferenceEquals(registered, socket))
                {
                    sockets.Remove(socket.friendID);
                }
            }
        }

        public void CloseSocket(CSteamID remoteSteamID)
        {
            SteamSocket socket = null;
            lock (socketsLock)
            {
                sockets.TryGetValue(remoteSteamID, out socket);
            }
            socket?.Close();
        }

        public void CloseAllSockets()
        {
            List<SteamSocket> toClose;
            lock (socketsLock)
            {
                toClose = new List<SteamSocket>(sockets.Values);
            }
            foreach (SteamSocket socket in toClose)
            {
                socket.Close();
            }
        }

        public void Update()
        {
            int packetsRead = 0;
            long bytesReadThisUpdate = 0;
            DrainChannel(0, true, ref packetsRead, ref bytesReadThisUpdate);
            // Reconnect probes use channel 1 only to trigger Steam's session
            // callback. Drain them so control packets cannot accumulate forever.
            DrainChannel(1, false, ref packetsRead, ref bytesReadThisUpdate);
        }

        private void DrainChannel(int channel, bool deliver,
            ref int packetsRead, ref long bytesReadThisUpdate)
        {
            uint messageSize;
            while (packetsRead < MaximumPacketsPerUpdate &&
                bytesReadThisUpdate < MaximumBytesPerUpdate &&
                SteamNetworking.IsP2PPacketAvailable(out messageSize, channel))
            {
                if (messageSize == 0)
                {
                    Plugin.LogWarning("Discarding an empty Steam packet.");
                    byte[] empty = Array.Empty<byte>();
                    SteamNetworking.ReadP2PPacket(empty, 0, out _, out _, channel);
                    packetsRead++;
                    continue;
                }
                if (messageSize > MaximumNativePacketBytes)
                {
                    // Steam's legacy API documents a 1MB packet ceiling. Do not
                    // trust a corrupt native size enough to allocate it.
                    Plugin.LogError($"Steam reported an oversized {messageSize}-byte packet; " +
                        "stopping packet processing for this update.");
                    break;
                }

                byte[] buffer = new byte[messageSize];
                uint bytesRead;
                CSteamID remoteSteamID;

                if (SteamNetworking.ReadP2PPacket(buffer, messageSize, out bytesRead,
                    out remoteSteamID, channel))
                {
                    packetsRead++;
                    if (bytesRead > messageSize)
                    {
                        Plugin.LogError("Steam returned more packet bytes than the supplied buffer.");
                        CloseSocket(remoteSteamID);
                        continue;
                    }
                    bytesReadThisUpdate += bytesRead;
                    if (!deliver || bytesRead == 0)
                        continue;
                    if (bytesRead != buffer.Length)
                        Array.Resize(ref buffer, checked((int)bytesRead));

                    SteamSocket socket;
                    lock (socketsLock)
                    {
                        sockets.TryGetValue(remoteSteamID, out socket);
                    }
                    if (socket != null)
                    {
                        socket.ReceiveData(buffer);
                    }
                    else
                    {
                        Plugin.LogWarning("Received message from unknown user: " + remoteSteamID);
                    }
                }
                else
                {
                    Plugin.LogWarning("Failed to read packet!");
                    break;
                }
            }
        }
    }
}
