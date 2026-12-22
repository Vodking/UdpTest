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
                Console.WriteLine("  dotnet run -- presence-client <host> <имя>"); //127.0.0.1
                Console.WriteLine("  dotnet run -- flood-sender <host> <count> True/False");
                Console.WriteLine("  dotnet run -- flood-receiver <BufferSize>");
                Console.WriteLine("  dotnet run -- reliable-server");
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
                case "flood-sender":
                    await Flood.FloodSender(args[1], int.Parse(args[2]), bool.Parse(args[3]));
                    break;
                case "flood-receiver":
                    await Flood.FloodReceive(int.Parse(args[1]));
                    break;
                case "chat-client":
                    if (args.Length >= 2 && args[1].Equals("discover", StringComparison.OrdinalIgnoreCase))
                    {
                        string discName = args.Length >= 3 ? args[2] : "User";
                        await ChatClientEnchance.Client(discName);
                        break;
                    }

                    if (args.Length < 3)
                    {
                        Console.WriteLine("Ошибка: укажите host и port.");
                        Console.WriteLine("Пример: chat-client 26.12.249.200 5001 Alex");
                        Console.WriteLine("Или авто-поиск: chat-client discover Alex");
                        return;
                    }

                    if (!int.TryParse(args[2], out int port))
                    {
                        Console.WriteLine($"Ошибка: некорректный порт '{args[2]}'.");
                        return;
                    }
                    await ChatClientEnchance.Client(args[1], port, args.Length >= 4 ? args[3] : "User");
                    break;

                case "chat-server":
                    string srvName = args.Length >= 2 ? args[1] : Environment.MachineName;
                    await ChatServerEnchance.Server(ChatServerEnchance.DefaultPort, srvName);
                    break;
                case "reliable-server":
                    {
                        double dropRate = args.Length > 1 && double.TryParse(args[1], out double d) ? d : 0.4;

                        using var cts = new CancellationTokenSource();
                        Console.CancelKeyPress += (_, e) =>
                        {
                            e.Cancel = true;
                            cts.Cancel();
                        };

                        await ReliableUdpServer.RunReliable (port: 5003, dropRate: dropRate, cts.Token);
                        break;
                    }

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
