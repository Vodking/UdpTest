using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Reflection;
using System.Text;

namespace UdpTest
{
    internal class Program
    {
        static void PrintOnline(ConcurrentDictionary<string, DateTime> usersDict)
        {
            var users = usersDict.Keys.ToList();
            string list = users.Count > 0 ? string.Join(", ", users) : "никого";
            Console.WriteLine($"    Онлайн ({users.Count}): {list}");
        }
        static async Task Main(string[] args) 
        {
            await Receiver(args);
        }
        static async Task Receiver(string[] args)
        {
            int counter = 0;
            const string name = "быбб";
            const int tcpPort = 5000;
            var timeout = TimeSpan.FromSeconds(6);
            var onlineUsers = new ConcurrentDictionary<string, DateTime>();
            using var udp = new UdpClient(9004);
            using var udpSend = new UdpClient();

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
                                Console.WriteLine($"[-] {user} ушёл по таймауту");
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
                if (text.Contains("DISCOVER"))
                {
                    Console.WriteLine($"DISCOVER от {r.RemoteEndPoint}: {text}");
                    string responseText = $"HERE|класс-101|{tcpPort}";
                    byte[] responseBytes = Encoding.UTF8.GetBytes(responseText);
                    await udp.SendAsync(responseBytes, r.RemoteEndPoint);
                }
                else if (text.StartsWith("ALIVE|"))
                {
                    string[] parts = text.Split('|', 2);
                    if (parts.Length == 2)
                    {
                        string user = parts[1];
                        bool isNew = !onlineUsers.ContainsKey(user);
                        onlineUsers[user] = DateTime.UtcNow;

                        if (isNew)
                        {
                            Console.WriteLine($"[+] {user} в сети");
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
                            Console.WriteLine($"[-] {user} вышла");
                            PrintOnline(onlineUsers);
                        }
                    }
                }
            }
        }
    }
    
}
