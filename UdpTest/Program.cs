using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;

namespace UdpTest
{
    internal class Program
    {

        static async Task Main(string[] args) 
        {
            if (args.Length == 0)
            {
                Console.WriteLine("Использование:");
                Console.WriteLine("  dotnet run -- discover-server <имя>");
                Console.WriteLine("  dotnet run -- discover-client");
                Console.WriteLine("  dotnet run -- presence-server");
                Console.WriteLine("  dotnet run -- presence-client <host> <имя>");
                return;
            }

            string mode = args[0].ToLower();

            switch (mode)
            {
                case "discover-server":
                    string serverName = args.Length > 1 ? args[1] : "класс-101";
                    await Receiver(serverName);
                    break;

                case "discover-client":
                    await Sender();
                    break;
                case "presence-server":

                    await Presence.ReceiverPresence();
                    break;
                case "presence-client":
                    await Presence.SenderPresence(args[1], args[2], Presence.DefaultPort);
                    break;

                default:
                    Console.WriteLine($"Неизвестный режим: {mode}");
                    break;
            }
        }
        public const int DiscoveryPort = 5001;
        static async Task Sender (
        string broadcastAddress = "255.255.255.255",
        int timeoutMs = 2000)
        {
            using var udp = new UdpClient(0) { EnableBroadcast = true };
            var broadcast = new IPEndPoint(IPAddress.Parse(broadcastAddress), DiscoveryPort);

            await udp.SendAsync(Encoding.UTF8.GetBytes("DISCOVER"), broadcast);

            using var cts = new CancellationTokenSource(timeoutMs);
            var found = new HashSet<(string Name, IPAddress Ip, int TcpPort)>();

            while (true)
            {
                UdpReceiveResult reply;
                try
                {
                    reply = await udp.ReceiveAsync(cts.Token);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                string text = Encoding.UTF8.GetString(reply.Buffer).Trim();
                string[] parts = text.Split('|');

                if (parts.Length != 3 ||
                    !string.Equals(parts[0], "HERE", StringComparison.Ordinal) ||
                    !int.TryParse(parts[2], out int tcpPort) ||
                    tcpPort is < 1 or > 65535)
                {
                    continue;
                }

                string serverName = parts[1];
                IPAddress serverIp = reply.RemoteEndPoint.Address.IsIPv4MappedToIPv6
                ? reply.RemoteEndPoint.Address.MapToIPv4()
                : reply.RemoteEndPoint.Address;

                if (found.Add((serverName, serverIp, tcpPort)))
                    Console.WriteLine($"{serverName} — {serverIp}, TCP-порт {tcpPort}");
            }

            if (found.Count == 0)
                Console.WriteLine("Серверы не найдены.");
        }
        static async Task Receiver(string name)
        {
            const int tcpPort = 5000;
            using var udp = new UdpClient(5001);
            using var udpSend = new UdpClient();
            while (true)
            {
                UdpReceiveResult r = await udp.ReceiveAsync();
                string text = Encoding.UTF8.GetString(r.Buffer);
                IPEndPoint from = r.RemoteEndPoint;
                if (text.Contains("DISCOVER"))
                {
                    Console.WriteLine($"DISCOVER от {r.RemoteEndPoint}: {text}");
                    string responseText = $"HERE|класс-101|{tcpPort}";
                    byte[] responseBytes = Encoding.UTF8.GetBytes(responseText);
                    await udp.SendAsync(responseBytes, r.RemoteEndPoint);
                }
            }
        }
    }
    
}
