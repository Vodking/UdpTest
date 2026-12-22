using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Text;
using System.Threading.Tasks;

namespace UdpTest
{
    internal static class Discovery
    {
        public const int UdpPort = 5000;
        public const string DiscoverRequest = "TCPTEST_DISCOVER";
        public const string ServerResponsePrefix = "TCPTEST_SERVER";

        public static byte[] BuildRequest() => Encoding.UTF8.GetBytes(DiscoverRequest);

        public static byte[] BuildResponse(string name, int tcpPort) =>
            Encoding.UTF8.GetBytes($"{ServerResponsePrefix} {tcpPort} {name}");

        public static bool TryParseResponse(string message, out string name, out int tcpPort)
        {
            name = "";
            tcpPort = 0;
            var parts = message.Split(' ', 3);
            if (parts.Length < 2 || parts[0] != ServerResponsePrefix) return false;
            if (!int.TryParse(parts[1], out tcpPort)) return false;
            name = parts.Length >= 3 ? parts[2] : "";
            return true;
        }
    }

    internal sealed record DiscoveredServer(string Name, IPAddress Address, int TcpPort);
}
