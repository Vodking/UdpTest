using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Intrinsics.Arm;
using System.Text;
using System.Threading.Tasks;

namespace UdpTest
{
    internal class Presence
    {
        public static async Task ReceiverPresence()
        {
            using var udp = new UdpClient(9004);
            const int tcpPort = 5000;
            var onlineUsers = new ConcurrentDictionary<string, DateTime>();
            var timeout = TimeSpan.FromSeconds(6);

            _ = Task.Run(async () =>
            {
                using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
                while (await timer.WaitForNextTickAsync())
                {
                    var now = DateTime.UtcNow;
                    foreach (var (user, lastSeen) in onlineUsers)
                    {
                        if (now - lastSeen > timeout)
                        {
                            if (onlineUsers.TryRemove(user, out _))
                            {
                                Console.WriteLine($"{user} ушёл по таймауту");
                                PrintOnline(onlineUsers);
                            }
                        }
                    }
                }
            });

            while (true)
            {
                UdpReceiveResult r = await udp.ReceiveAsync();
                string text = Encoding.UTF8.GetString(r.Buffer);
                IPEndPoint from = r.RemoteEndPoint;
               
                if (text.StartsWith("ALIVE|"))
                {
                    string[] parts = text.Split('|', 2);
                    if (parts.Length == 2)
                    {
                        string user = parts[1];
                        bool isNew = !onlineUsers.ContainsKey(user);
                        onlineUsers[user] = DateTime.UtcNow;

                        if (isNew)
                        {
                            Console.WriteLine($"{user} в сети");
                            PrintOnline(onlineUsers);
                        }
                    }
                }
                else if (text.StartsWith("BYE|"))
                {
                    string[] parts = text.Split('|', 2);
                    if (parts.Length == 2)
                    {
                        string user = parts[1];
                        if (onlineUsers.TryRemove(user, out _))
                        {
                            Console.WriteLine($"{user} вышла");
                            PrintOnline(onlineUsers);
                        }
                    }
                }
            }
        }

        public const int DefaultPort = 9004;

        public static async Task SenderPresence(
            string host,
            string name,
            int port = DefaultPort)
        {
            using var udp = new UdpClient(0);
            var server = new IPEndPoint(IPAddress.Parse(host), port);
            using var cts = new CancellationTokenSource();

            Task sendLoop = Task.Run(async () =>
            {
                using var timer = new PeriodicTimer(TimeSpan.FromSeconds(2));
                byte[] alive = Encoding.UTF8.GetBytes($"ALIVE|{name}");

                try
                {
                    do
                    {
                        await udp.SendAsync(alive, server, cts.Token);
                    }
                    while (await timer.WaitForNextTickAsync(cts.Token));
                }
                catch (OperationCanceledException)
                {
                }
            });

            Console.WriteLine($"Клиент \"{name}\" запущен. Нажмите Enter для выхода.");
            await Task.Run(Console.ReadLine);

            cts.Cancel();
            await sendLoop;

            byte[] bye = Encoding.UTF8.GetBytes($"BYE|{name}");
            await udp.SendAsync(bye, server);
        }

        static void PrintOnline(ConcurrentDictionary<string, DateTime> usersDict)
        {
            var users = usersDict.Keys.ToList();
            string list = users.Count > 0 ? string.Join(", ", users) : "никого";
            Console.WriteLine($"    Онлайн ({users.Count}): {list}");
        }
    }
}
