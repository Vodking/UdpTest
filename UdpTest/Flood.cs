using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace UdpTest
{
    internal class Flood
    {
        public static async Task FloodReceive(int? receiveBufferSize)
        {
            int port = 5002;
            using var udp = new UdpClient(port);

            if (receiveBufferSize.HasValue)
            {
                udp.Client.ReceiveBufferSize = receiveBufferSize.Value;
            }

            Console.WriteLine($"Receiver запущен на порту {port}. ReceiveBufferSize = {udp.Client.ReceiveBufferSize} байт.");

            var receivedIds = new HashSet<int>();
            int? expectedFromClient = null;
            IPEndPoint? clientEp = null;

            while (true)
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                try
                {
                    UdpReceiveResult result = await udp.ReceiveAsync(cts.Token);
                    clientEp = result.RemoteEndPoint;

                    string text = Encoding.UTF8.GetString(result.Buffer);
                    if (text.StartsWith("END|"))
                    {
                        if (int.TryParse(text.AsSpan(4), out int total))
                        {
                            expectedFromClient = total;
                        }
                        break;
                    }

                    if (result.Buffer.Length < 4) continue;
                    int seq = BinaryPrimitives.ReadInt32BigEndian(result.Buffer.AsSpan(0, 4));
                    receivedIds.Add(seq);
                }
                catch (OperationCanceledException)
                {
                    if (receivedIds.Count > 0) break;
                }
            }

            int expected = expectedFromClient ?? (receivedIds.Count > 0 ? receivedIds.Max() + 1 : 0);
            int lost = Math.Max(0, expected - receivedIds.Count);
            double lossPercent = expected > 0 ? (double)lost / expected * 100.0 : 0.0;

            string report = $"Получено: {receivedIds.Count} из {expected}. Потеряно: {lost} ({lossPercent:F2}%)";
            Console.WriteLine(report);

            if (clientEp != null)
            {
                byte[] replyBytes = Encoding.UTF8.GetBytes(report);
                await udp.SendAsync(replyBytes, clientEp);
            }
        }

        public static async Task FloodSender(string host, int count, bool useDelay0)
        {
            using var udp = new UdpClient();
            var endpoint = new IPEndPoint(IPAddress.Parse(host), 5001);
            byte[] payload = new byte[512]; 

            Console.WriteLine($"Отправка {count} пакетов (Task.Delay(0) = {useDelay0})...");

            for (int i = 0; i < count; i++)
            {

                BinaryPrimitives.WriteInt32BigEndian(payload.AsSpan(0, 4), i);
                await udp.SendAsync(payload, endpoint);

                if (useDelay0)
                {
                    await Task.Delay(0);
                }
            }


            BinaryPrimitives.WriteInt32BigEndian(payload.AsSpan(0, 4), -1);
            for (int i = 0; i < 5; i++)
            {
                await udp.SendAsync(payload, endpoint);
            }

            Console.WriteLine("Отправка завершена.");
        }
    }
}
