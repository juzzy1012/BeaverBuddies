using System;
using System.IO;
using System.IO.Compression;
using System.Text;

namespace TimberNet
{
    public static class CompressionUtils
    {
        public const int DefaultMaxDecompressedBytes = 32 * 1024 * 1024;

        private static readonly Encoding StrictUtf8 =
            new UTF8Encoding(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
        private static readonly uint[] Crc32Table = CreateCrc32Table();

        public static byte[] Compress(string text)
        {
            return Compress(text, DefaultMaxDecompressedBytes);
        }

        public static byte[] Compress(string text, int maxUncompressedBytes)
        {
            if (text == null)
                throw new ArgumentNullException(nameof(text));
            ValidateLimit(maxUncompressedBytes, nameof(maxUncompressedBytes));

            int byteCount = StrictUtf8.GetByteCount(text);
            if (byteCount > maxUncompressedBytes)
            {
                throw new InvalidDataException(
                    $"Message is {byteCount} UTF-8 bytes; maximum is {maxUncompressedBytes}.");
            }

            byte[] inputBytes = StrictUtf8.GetBytes(text);
            using (var output = new MemoryStream())
            {
                // Fastest, not Optimal: these are small JSON frames sent several
                // times a second on the send thread. Optimal costs materially
                // more CPU for a negligible size win at this payload scale.
                using (var gzip = new GZipStream(output, CompressionLevel.Fastest))
                {
                    gzip.Write(inputBytes, 0, inputBytes.Length);
                }
                return output.ToArray();
            }
        }

        public static string Decompress(byte[] compressedData,
            int maxDecompressedBytes = DefaultMaxDecompressedBytes)
        {
            if (compressedData == null)
                throw new ArgumentNullException(nameof(compressedData));
            ValidateLimit(maxDecompressedBytes, nameof(maxDecompressedBytes));
            if (compressedData.Length == 0)
                throw new InvalidDataException("Compressed message is empty.");
            ValidateGzipHeader(compressedData);

            using (var input = new MemoryStream(compressedData))
            using (var gzip = new GZipStream(input, CompressionMode.Decompress))
            using (var output = new MemoryStream())
            {
                byte[] buffer = new byte[8192];
                int bytesRead;
                while ((bytesRead = gzip.Read(buffer, 0, buffer.Length)) > 0)
                {
                    if (output.Length + bytesRead > maxDecompressedBytes)
                    {
                        throw new InvalidDataException(
                            $"Compressed message exceeds the {maxDecompressedBytes}-byte limit.");
                    }
                    output.Write(buffer, 0, bytesRead);
                }
                byte[] decompressed = output.ToArray();
                ValidateGzipTrailer(compressedData, decompressed);
                try
                {
                    return StrictUtf8.GetString(decompressed);
                }
                catch (DecoderFallbackException exception)
                {
                    throw new InvalidDataException(
                        "Compressed message does not contain valid UTF-8.", exception);
                }
            }
        }

        private static void ValidateLimit(int limit, string parameterName)
        {
            if (limit <= 0)
                throw new ArgumentOutOfRangeException(parameterName, "Byte limit must be positive.");
        }

        private static void ValidateGzipHeader(byte[] compressedData)
        {
            // RFC 1952 requires a ten-byte header, a non-empty DEFLATE stream,
            // and an eight-byte trailer. GZipStream is intentionally tolerant
            // of some truncated inputs, so validate the protocol envelope too.
            if (compressedData.Length < 18 ||
                compressedData[0] != 0x1F ||
                compressedData[1] != 0x8B ||
                compressedData[2] != 8 ||
                (compressedData[3] & 0xE0) != 0)
            {
                throw new InvalidDataException("Compressed message has an invalid gzip header.");
            }
        }

        private static void ValidateGzipTrailer(byte[] compressedData, byte[] decompressed)
        {
            int trailer = compressedData.Length - 8;
            uint expectedCrc = ReadUInt32LittleEndian(compressedData, trailer);
            uint expectedSize = ReadUInt32LittleEndian(compressedData, trailer + 4);
            uint actualCrc = ComputeCrc32(decompressed);
            if (expectedSize != (uint)decompressed.Length || expectedCrc != actualCrc)
            {
                throw new InvalidDataException(
                    "Compressed message is truncated or has an invalid gzip checksum.");
            }
        }

        private static uint ReadUInt32LittleEndian(byte[] bytes, int offset)
        {
            return bytes[offset] |
                ((uint)bytes[offset + 1] << 8) |
                ((uint)bytes[offset + 2] << 16) |
                ((uint)bytes[offset + 3] << 24);
        }

        private static uint ComputeCrc32(byte[] bytes)
        {
            uint crc = uint.MaxValue;
            foreach (byte value in bytes)
                crc = Crc32Table[(crc ^ value) & 0xFF] ^ (crc >> 8);
            return ~crc;
        }

        private static uint[] CreateCrc32Table()
        {
            var table = new uint[256];
            for (uint index = 0; index < table.Length; index++)
            {
                uint value = index;
                for (int bit = 0; bit < 8; bit++)
                    value = (value & 1) != 0 ? 0xEDB88320U ^ (value >> 1) : value >> 1;
                table[index] = value;
            }
            return table;
        }
    }
}
