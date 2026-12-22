using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace UdpTest
{

    public static class ChatClientEnchance
    {
        private const int DiscoveryPort = 5000;

        private const int MaxAttempts = 5;
        private const int AttemptTimeoutMs = 300;

        private static async Task<List<DiscoveredServer>> DiscoverServersAsync(string broadcastAddress)
        {
            using var udp = new UdpClient(0) { EnableBroadcast = true };

            long seq = Random.Shared.NextInt64(1, long.MaxValue);
            byte[] request = Encoding.UTF8.GetBytes($"DISCOVER|{seq}");

            var targets = new[]
            {
        new IPEndPoint(IPAddress.Parse(broadcastAddress), DiscoveryPort),
        new IPEndPoint(IPAddress.Loopback, DiscoveryPort)
    };

            var servers = new List<DiscoveredServer>();
            var seen = new HashSet<(string, IPAddress, int)>();

            for (int attempt = 1; attempt <= MaxAttempts; attempt++)
            {
                foreach (var target in targets)
                {
                    try { await udp.SendAsync(request, request.Length, target); }
                    catch (SocketException) { }
                }

                Console.WriteLine($"Попытка {attempt}/{MaxAttempts}: DISCOVER|{seq}...");

                bool gotAck = false;
                var deadline = DateTime.UtcNow.AddMilliseconds(AttemptTimeoutMs);

                while (DateTime.UtcNow < deadline)
                {
                    var remaining = deadline - DateTime.UtcNow;
                    using var cts = new CancellationTokenSource(remaining);

                    try
                    {
                        var reply = await udp.ReceiveAsync(cts.Token);
                        string text = Encoding.UTF8.GetString(reply.Buffer).Trim();
                        string[] parts = text.Split('|');

                        // ACK|seq|HERE|name|port
                        if (parts.Length >= 5
                            && parts[0] == "ACK"
                            && long.TryParse(parts[1], out long ackSeq)
                            && ackSeq == seq
                            && parts[2] == "HERE"
                            && int.TryParse(parts[4], out int tcpPort))
                        {
                            gotAck = true;

                            IPAddress ip = reply.RemoteEndPoint.Address.IsIPv4MappedToIPv6
                                ? reply.RemoteEndPoint.Address.MapToIPv4()
                                : reply.RemoteEndPoint.Address;

                            if (seen.Add((parts[3], ip, tcpPort)))
                            {
                                servers.Add(new DiscoveredServer(parts[3], ip, tcpPort));
                                Console.WriteLine($"  + {parts[3]} ({ip}:{tcpPort})");
                            }
                        }
                    }
                    catch (OperationCanceledException) { break; }
                    catch (SocketException) { break; }
                }

                if (gotAck)
                {
                    Console.WriteLine($"ACK|{seq} получен.");
                    break;                     // хотя бы один сервер ответил — выходим
                }

                if (attempt < MaxAttempts)
                    Console.WriteLine($"ACK|{seq} не получен, повтор...");
            }

            if (servers.Count == 0)
                Console.WriteLine($"После {MaxAttempts} попыток серверы не найдены.");

            return servers;
        }
        public static async Task Client(string userName)
        {
            Console.WriteLine("Поиск серверов в локальной сети (UDP broadcast)...");
            var servers = await DiscoveryClient.DiscoverAsync(TimeSpan.FromSeconds(3));

            if (servers.Count == 0)
            {
                Console.WriteLine("Серверы не найдены. Проверьте сеть/фаервол и что сервер запущен.");
                return;
            }

            Console.WriteLine($"Найдено серверов: {servers.Count}");
            for (int i = 0; i < servers.Count; i++)
            {
                var s = servers[i];
                Console.WriteLine($"  {i + 1}. {s.Name} — {s.Address}:{s.TcpPort}");
            }

            Console.Write("Выберите сервер (номер): ");
            string? input = Console.ReadLine();
            if (!int.TryParse(input, out int choice) || choice < 1 || choice > servers.Count)
            {
                Console.WriteLine("Некорректный выбор.");
                return;
            }

            var selected = servers[choice - 1];
            await Client(selected.Address.ToString(), selected.TcpPort, userName);
        }

        public static async Task Client(string host, int port, string userName)
        {
            using var cts = new CancellationTokenSource();
            Console.CancelKeyPress += (_, e) =>
            {
                e.Cancel = true;
                cts.Cancel();
            };

            try
            {
                using var client = new TcpClient();
                await client.ConnectAsync(host, port, cts.Token);
                NetworkStream stream = client.GetStream();

                await FrameIOEnchance.WriteFrameAsync(stream, userName, cts.Token);
                Console.WriteLine($"Подключено к {host}:{port} как '{userName}'. Введите сообщение и нажмите Enter:");

                Task receiveTask = ReceiveLoopAsync(stream, cts.Token);
                Task sendTask = SendLoopAsync(stream, cts.Token);

                await Task.WhenAny(receiveTask, sendTask);
                cts.Cancel();

                await Task.WhenAll(IgnoreCancellation(receiveTask), IgnoreCancellation(sendTask));
            }
            catch (OperationCanceledException)
            {

            }
            catch (Exception ex)
            {
                Console.WriteLine($"Ошибка подключения: {ex.Message}");
            }
        }

        private static async Task ReceiveLoopAsync(NetworkStream stream, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    string? frame = await FrameIOEnchance.ReadFrameAsync(stream, ct);
                    if (frame is null)
                    {
                        Console.WriteLine("\nСервер закрыл соединение.");
                        break;
                    }

                    Console.WriteLine(frame);
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                Console.WriteLine($"\nПотеряно соединение с сервером: {ex.Message}");
            }
        }

        private static async Task SendLoopAsync(NetworkStream stream, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    string? line = await Task.Run(() => Console.ReadLine(), ct);
                    if (line is null)
                    {
                        break;
                    }

                    if (line.Length == 0)
                    {
                        continue;
                    }

                    await FrameIOEnchance.WriteFrameAsync(stream, line, ct);
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (Exception ex)
            {
                Console.WriteLine($"Не удалось отправить сообщение: {ex.Message}");
            }
        }

        private static async Task IgnoreCancellation(Task task)
        {
            try
            {
                await task;
            }
            catch (OperationCanceledException)
            {
            }
        }
    }
}
