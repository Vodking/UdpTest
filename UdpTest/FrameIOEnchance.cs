using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace UdpTest
{
    internal class FrameIOEnchance
    {
        public const int MaxFrameSize = 64 * 1024;
        public static async Task WriteFrameAsync(Stream stream, string text, CancellationToken ct = default)
        {
            byte[] payload = Encoding.UTF8.GetBytes(text);
            if (payload.Length > MaxFrameSize)
            {
                throw new ArgumentException($"Размер кадра ({payload.Length} Б) превышает лимит {MaxFrameSize} Б.", nameof(text));
            }

            byte[] header = new byte[4];
            BinaryPrimitives.WriteInt32BigEndian(header, payload.Length);

            await stream.WriteAsync(header, ct);
            await stream.WriteAsync(payload, ct);
            await stream.FlushAsync(ct);
        }
        public static async Task<string?> ReadFrameAsync(Stream stream, CancellationToken ct = default)
        {
            byte[] header = new byte[4];
            int headerRead = await ReadExactOrZeroAsync(stream, header, ct);
            if (headerRead == 0)
            {
                // Соединение штатно закрыто между кадрами
                return null;
            }
            if (headerRead < 4)
            {
                // Обрыв посреди заголовка длины
                throw new EndOfStreamException("Соединение закрыто до получения полного заголовка кадра.");
            }

            int length = BinaryPrimitives.ReadInt32BigEndian(header);
            if (length < 0 || length > MaxFrameSize)
            {
                throw new InvalidDataException($"Некорректная длина кадра: {length} байт.");
            }

            if (length == 0)
            {
                return string.Empty;
            }

            byte[] payload = new byte[length];
            int payloadRead = await ReadExactOrZeroAsync(stream, payload, ct);
            if (payloadRead < length)
            {
                throw new EndOfStreamException("Соединение закрыто до получения полного тела кадра.");
            }

            return Encoding.UTF8.GetString(payload);
        }

        private static async Task<int> ReadExactOrZeroAsync(Stream stream, byte[] buffer, CancellationToken ct)
        {
            int totalRead = 0;

            while (totalRead < buffer.Length)
            {
                int read = await stream.ReadAsync(buffer.AsMemory(totalRead, buffer.Length - totalRead), ct);
                if (read == 0)
                {
                    return totalRead;
                }
                totalRead += read;
            }

            return totalRead;
        }
    }
}
