using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;

namespace UdpTest
{
    public static class ReliableUdpServer
    {
        public static async Task RunReliable (
            int port = 5003,
            double dropRate = 0.4,
            CancellationToken ct = default)
        {
            using var udp = new UdpClient(port);
            var lastAckedSeq = new ConcurrentDictionary<IPEndPoint, int>();

            Console.WriteLine($"Reliable-сервер слушает UDP {port} (имитация потерь: {dropRate:P0}).");

            while (!ct.IsCancellationRequested)
            {
                UdpReceiveResult packet;
                try
                {
                    packet = await udp.ReceiveAsync(ct);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                string raw = Encoding.UTF8.GetString(packet.Buffer).Trim();

                // Имитация потери входящей датаграммы
                if (Random.Shared.NextDouble() < dropRate)
                {
                    Console.WriteLine($"  [ПОТЕРЯ] Пакет от {packet.RemoteEndPoint} проигнорирован: { raw}");
                    continue;
                }
                // Ожидаем формат MSG|<номер>|<текст>
                string[] parts = raw.Split('|', 3);
                if (parts.Length < 3 ||
                    !string.Equals(parts[0], "MSG", StringComparison.Ordinal) ||
                    !int.TryParse(parts[1], out int msgId))
            {
                    continue;
                }

                string text = parts[2];

                // Защита от дубликатов (если клиент не дождался прошлого ACK и повторил отправку)
                int prevId = lastAckedSeq.GetOrAdd(packet.RemoteEndPoint, 0);
                if (msgId > prevId)
                {
                    lastAckedSeq[packet.RemoteEndPoint] = msgId;
                    Console.WriteLine($"[{packet.RemoteEndPoint}] #{msgId}: {text}");
                }
                else
                {
                    Console.WriteLine($"  [ДУБЛЬ] Повторный пакет #{msgId} от {packet.RemoteEndPoint} — шлём ACK повторно");
                }

                byte[] ack = Encoding.UTF8.GetBytes($"ACK|{msgId}");
                await udp.SendAsync(ack, packet.RemoteEndPoint, ct);
            }
        }
    }
}
