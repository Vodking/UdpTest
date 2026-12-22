using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace UdpTest
{
    internal static class DiscoveryClient
    {
        public static async Task<List<DiscoveredServer>> DiscoverAsync(TimeSpan timeout, CancellationToken ct = default)
        {
            var servers = new List<DiscoveredServer>();
            var seen = new HashSet<string>();

            using var udp = new UdpClient();
            udp.EnableBroadcast = true;

            byte[] request = Discovery.BuildRequest();

            try
            {
                await udp.SendAsync(request, request.Length,
                    new IPEndPoint(IPAddress.Broadcast, Discovery.UdpPort));
            }
            catch (SocketException)
            {
            }

            try
            {
                await udp.SendAsync(request, request.Length,
                    new IPEndPoint(IPAddress.Loopback, Discovery.UdpPort));
            }
            catch (SocketException) {}

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(timeout);

            try
            {
                while (!cts.IsCancellationRequested)
                {
                    UdpReceiveResult result;
                    try
                    {
                        result = await udp.ReceiveAsync(cts.Token);
                    }
                    catch (OperationCanceledException) { break; }
                    catch (SocketException) { break; }

                    string message = Encoding.UTF8.GetString(result.Buffer);
                    if (!Discovery.TryParseResponse(message, out string name, out int port))
                        continue;

                    string key = $"{result.RemoteEndPoint.Address}:{port}";
                    if (!seen.Add(key)) continue;

                    servers.Add(new DiscoveredServer(
                        string.IsNullOrWhiteSpace(name) ? result.RemoteEndPoint.Address.ToString() : name,
                        result.RemoteEndPoint.Address,
                        port));
                }
            }
            catch (OperationCanceledException) { }

            return servers;
        }
    }
}
