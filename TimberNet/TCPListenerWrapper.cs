using Newtonsoft.Json.Linq;
using System;
using System.Collections.Generic;
using System.Net.Sockets;
using System.Net;
using System.Text;
using System.Threading.Tasks;

namespace TimberNet
{

    public class TCPListenerWrapper : ISocketListener
    {
        private readonly TcpListener listener;

        public TCPListenerWrapper(int port)
        {
            // Prefer one dual-mode socket, but retain direct-connect TCP on
            // platforms where IPv6 is unavailable instead of failing before the
            // multi-transport fallback can even start.
            try
            {
                listener = new TcpListener(IPAddress.IPv6Any, port);
                listener.Server.SetSocketOption(
                    SocketOptionLevel.IPv6, SocketOptionName.IPv6Only, false);
            }
            catch (Exception exception) when (
                exception is SocketException || exception is NotSupportedException)
            {
                listener = new TcpListener(IPAddress.Any, port);
            }
        }

        public ISocketStream AcceptClient()
        {
            return new TCPClientWrapper(listener.AcceptTcpClient());
        }

        public void Start()
        {
            listener.Start();
        }

        public void Stop()
        {
            listener.Stop();
        }
    }
}
