using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;

namespace TimberNet
{
    public enum MapArchiveFailure
    {
        None,
        MissingData,
        ArchiveTooSmall,
        ArchiveTooLarge,
        InvalidSignature,
        InvalidArchive,
        EmptyArchive,
        TooManyEntries,
        InvalidEntryPath,
        DuplicateEntry,
        EntryTooLarge,
        ExpandedArchiveTooLarge,
        CompressionRatioExceeded,
        EncryptedEntry,
        UnsupportedArchive,
        EntryReadFailed,
        EntryLengthMismatch,
        ChecksumMismatch,
    }

    public sealed class MapArchiveValidationOptions
    {
        public int MaximumArchiveBytes { get; set; } = TimberNetBase.MAX_MAP_SIZE;
        public int MaximumEntries { get; set; } = 16_384;
        public long MaximumEntryBytes { get; set; } = TimberNetBase.MAX_MAP_SIZE;
        public long MaximumExpandedBytes { get; set; } =
            (long)TimberNetBase.MAX_MAP_SIZE * 4;
        public double MaximumCompressionRatio { get; set; } = 1_000;
        public int MaximumEntryPathLength { get; set; } = 1_024;
        public bool VerifyEntryData { get; set; } = true;

        internal void Validate()
        {
            if (MaximumArchiveBytes <= 0)
                throw new ArgumentOutOfRangeException(nameof(MaximumArchiveBytes));
            if (MaximumEntries <= 0)
                throw new ArgumentOutOfRangeException(nameof(MaximumEntries));
            if (MaximumEntryBytes < 0)
                throw new ArgumentOutOfRangeException(nameof(MaximumEntryBytes));
            if (MaximumExpandedBytes < 0)
                throw new ArgumentOutOfRangeException(nameof(MaximumExpandedBytes));
            if (MaximumCompressionRatio <= 0 ||
                double.IsNaN(MaximumCompressionRatio))
            {
                throw new ArgumentOutOfRangeException(nameof(MaximumCompressionRatio));
            }
            if (MaximumEntryPathLength <= 0)
                throw new ArgumentOutOfRangeException(nameof(MaximumEntryPathLength));
        }
    }

    public readonly struct MapArchiveValidationResult
    {
        internal MapArchiveValidationResult(MapArchiveFailure failure, string message,
            int entryCount, long expandedBytes)
        {
            Failure = failure;
            Message = message;
            EntryCount = entryCount;
            ExpandedBytes = expandedBytes;
        }

        public bool IsValid => Failure == MapArchiveFailure.None;
        public MapArchiveFailure Failure { get; }
        public string Message { get; }
        public int EntryCount { get; }
        public long ExpandedBytes { get; }
    }

    /// <summary>
    /// Performs bounded structural and content validation before a received save
    /// archive is persisted or passed to the game loader.
    /// </summary>
    public static class MapArchiveValidator
    {
        private const uint LocalFileHeaderSignature = 0x04034B50;
        private const uint CentralDirectoryHeaderSignature = 0x02014B50;
        private const uint EndOfCentralDirectorySignature = 0x06054B50;
        private static readonly uint[] Crc32Table = CreateCrc32Table();

        public static bool TryValidate(byte[]? data, out string error)
        {
            MapArchiveValidationResult result = Validate(data);
            error = result.Message;
            return result.IsValid;
        }

        public static MapArchiveValidationResult Validate(byte[]? data,
            MapArchiveValidationOptions? options = null)
        {
            options ??= new MapArchiveValidationOptions();
            options.Validate();

            if (data == null)
                return Failure(MapArchiveFailure.MissingData, "Map data is missing.");
            if (data.Length < 4)
                return Failure(MapArchiveFailure.ArchiveTooSmall,
                    "Map archive is too small to contain a ZIP header.");
            if (data.Length > options.MaximumArchiveBytes)
            {
                return Failure(MapArchiveFailure.ArchiveTooLarge,
                    $"Map archive is {data.Length} bytes; maximum is " +
                    $"{options.MaximumArchiveBytes} bytes.");
            }
            if (ReadUInt32LittleEndian(data, 0) != LocalFileHeaderSignature)
            {
                return Failure(MapArchiveFailure.InvalidSignature,
                    "Map archive does not begin with a ZIP local-file header.");
            }

            try
            {
                if (!TryReadCentralDirectory(data, options.MaximumEntries,
                    out List<CentralEntry> centralEntries,
                    out MapArchiveValidationResult centralFailure))
                {
                    return centralFailure;
                }

                using (var stream = new MemoryStream(data, writable: false))
                using (var archive = new ZipArchive(stream, ZipArchiveMode.Read,
                    leaveOpen: false))
                {
                    if (archive.Entries.Count == 0)
                    {
                        return Failure(MapArchiveFailure.EmptyArchive,
                            "Map archive contains no entries.");
                    }
                    if (archive.Entries.Count > options.MaximumEntries)
                    {
                        return Failure(MapArchiveFailure.TooManyEntries,
                            $"Map archive contains {archive.Entries.Count} entries; " +
                            $"maximum is {options.MaximumEntries}.");
                    }
                    if (archive.Entries.Count != centralEntries.Count)
                    {
                        return Failure(MapArchiveFailure.InvalidArchive,
                            "ZIP entry count disagrees with its central directory.");
                    }

                    var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                    long expandedBytes = 0;
                    int fileCount = 0;
                    byte[] readBuffer = new byte[32 * 1024];

                    for (int entryIndex = 0; entryIndex < archive.Entries.Count;
                        entryIndex++)
                    {
                        ZipArchiveEntry entry = archive.Entries[entryIndex];
                        CentralEntry centralEntry = centralEntries[entryIndex];
                        string name = entry.FullName;
                        if (!IsSafeEntryPath(name, options.MaximumEntryPathLength))
                        {
                            return Failure(MapArchiveFailure.InvalidEntryPath,
                                $"Map archive contains an unsafe entry path: '{name}'.",
                                archive.Entries.Count, expandedBytes);
                        }
                        if (!names.Add(name))
                        {
                            return Failure(MapArchiveFailure.DuplicateEntry,
                                $"Map archive contains a duplicate entry: '{name}'.",
                                archive.Entries.Count, expandedBytes);
                        }

                        bool directory = name.EndsWith("/", StringComparison.Ordinal) ||
                            name.EndsWith("\\", StringComparison.Ordinal);
                        if (directory)
                            continue;
                        fileCount++;

                        long entryLength = entry.Length;
                        long compressedLength = entry.CompressedLength;
                        if (entryLength != centralEntry.UncompressedLength ||
                            compressedLength != centralEntry.CompressedLength)
                        {
                            return Failure(MapArchiveFailure.InvalidArchive,
                                $"Archive entry '{name}' disagrees with its " +
                                "central-directory lengths.", archive.Entries.Count,
                                expandedBytes);
                        }
                        if (entryLength > options.MaximumEntryBytes)
                        {
                            return Failure(MapArchiveFailure.EntryTooLarge,
                                $"Archive entry '{name}' expands to {entryLength} bytes; " +
                                $"maximum is {options.MaximumEntryBytes}.",
                                archive.Entries.Count, expandedBytes);
                        }
                        if (entryLength > options.MaximumExpandedBytes - expandedBytes)
                        {
                            return Failure(MapArchiveFailure.ExpandedArchiveTooLarge,
                                $"Map archive expands beyond the " +
                                $"{options.MaximumExpandedBytes}-byte limit.",
                                archive.Entries.Count, expandedBytes);
                        }
                        expandedBytes += entryLength;

                        double ratio = entryLength == 0
                            ? 0
                            : entryLength / (double)Math.Max(1, compressedLength);
                        if (ratio > options.MaximumCompressionRatio)
                        {
                            return Failure(MapArchiveFailure.CompressionRatioExceeded,
                                $"Archive entry '{name}' has compression ratio " +
                                $"{ratio:0.##}; maximum is " +
                                $"{options.MaximumCompressionRatio:0.##}.",
                                archive.Entries.Count, expandedBytes);
                        }

                        if (options.VerifyEntryData)
                        {
                            long actualLength = 0;
                            uint checksum = 0xFFFFFFFF;
                            try
                            {
                                using (Stream entryStream = entry.Open())
                                {
                                    int bytesRead;
                                    while ((bytesRead = entryStream.Read(readBuffer, 0,
                                        readBuffer.Length)) > 0)
                                    {
                                        actualLength += bytesRead;
                                        checksum = UpdateCrc32(checksum, readBuffer,
                                            bytesRead);
                                        if (actualLength > entryLength ||
                                            actualLength > options.MaximumEntryBytes)
                                        {
                                            return Failure(
                                                MapArchiveFailure.EntryLengthMismatch,
                                                $"Archive entry '{name}' exceeded its " +
                                                "declared or configured length.",
                                                archive.Entries.Count, expandedBytes);
                                        }
                                    }
                                }
                            }
                            catch (Exception exception) when (
                                exception is InvalidDataException ||
                                exception is IOException ||
                                exception is NotSupportedException ||
                                exception is InvalidOperationException)
                            {
                                return Failure(MapArchiveFailure.EntryReadFailed,
                                    $"Archive entry '{name}' could not be read: " +
                                    exception.Message, archive.Entries.Count,
                                    expandedBytes);
                            }
                            if (actualLength != entryLength)
                            {
                                return Failure(MapArchiveFailure.EntryLengthMismatch,
                                    $"Archive entry '{name}' declared {entryLength} " +
                                    $"bytes but produced {actualLength}.",
                                    archive.Entries.Count, expandedBytes);
                            }
                            checksum ^= 0xFFFFFFFF;
                            if (checksum != centralEntry.Crc32)
                            {
                                return Failure(MapArchiveFailure.ChecksumMismatch,
                                    $"Archive entry '{name}' failed its CRC-32 " +
                                    "integrity check.", archive.Entries.Count,
                                    expandedBytes);
                            }
                        }
                    }

                    if (fileCount == 0)
                    {
                        return Failure(MapArchiveFailure.EmptyArchive,
                            "Map archive contains no file entries.",
                            archive.Entries.Count, expandedBytes);
                    }

                    return new MapArchiveValidationResult(MapArchiveFailure.None,
                        string.Empty, archive.Entries.Count, expandedBytes);
                }
            }
            catch (Exception exception) when (
                exception is InvalidDataException ||
                exception is IOException ||
                exception is ArgumentException ||
                exception is NotSupportedException ||
                exception is InvalidOperationException)
            {
                return Failure(MapArchiveFailure.InvalidArchive,
                    "Map archive is invalid: " + exception.Message);
            }
        }

        private static bool IsSafeEntryPath(string path, int maximumLength)
        {
            if (string.IsNullOrEmpty(path) || path.Length > maximumLength ||
                path.IndexOf('\0') >= 0 || path[0] == '/' || path[0] == '\\')
            {
                return false;
            }
            if (path.Length >= 2 && char.IsLetter(path[0]) && path[1] == ':')
                return false;

            string[] segments = path.Replace('\\', '/').Split('/');
            foreach (string segment in segments)
            {
                if (segment == "..")
                    return false;
            }
            return true;
        }

        private static uint ReadUInt32LittleEndian(byte[] data, int offset) =>
            (uint)(data[offset] |
                data[offset + 1] << 8 |
                data[offset + 2] << 16 |
                data[offset + 3] << 24);

        private static ushort ReadUInt16LittleEndian(byte[] data, int offset) =>
            (ushort)(data[offset] | data[offset + 1] << 8);

        private static bool TryReadCentralDirectory(byte[] data, int maximumEntries,
            out List<CentralEntry> entries,
            out MapArchiveValidationResult failure)
        {
            entries = new List<CentralEntry>();
            failure = default;
            int minimumOffset = Math.Max(0, data.Length - (ushort.MaxValue + 22));
            int endOffset = -1;
            for (int offset = data.Length - 22; offset >= minimumOffset; offset--)
            {
                if (ReadUInt32LittleEndian(data, offset) ==
                    EndOfCentralDirectorySignature)
                {
                    ushort commentLength = ReadUInt16LittleEndian(data, offset + 20);
                    if (offset + 22 + commentLength == data.Length)
                    {
                        endOffset = offset;
                        break;
                    }
                }
            }
            if (endOffset < 0)
            {
                failure = Failure(MapArchiveFailure.InvalidArchive,
                    "ZIP end-of-central-directory record is missing or truncated.");
                return false;
            }

            ushort diskNumber = ReadUInt16LittleEndian(data, endOffset + 4);
            ushort centralDisk = ReadUInt16LittleEndian(data, endOffset + 6);
            ushort entriesOnDisk = ReadUInt16LittleEndian(data, endOffset + 8);
            ushort totalEntries = ReadUInt16LittleEndian(data, endOffset + 10);
            uint centralSize = ReadUInt32LittleEndian(data, endOffset + 12);
            uint centralOffset = ReadUInt32LittleEndian(data, endOffset + 16);
            if (diskNumber != 0 || centralDisk != 0 || entriesOnDisk != totalEntries)
            {
                failure = Failure(MapArchiveFailure.UnsupportedArchive,
                    "Multi-disk ZIP archives are not supported.");
                return false;
            }
            if (totalEntries == ushort.MaxValue || centralSize == uint.MaxValue ||
                centralOffset == uint.MaxValue)
            {
                failure = Failure(MapArchiveFailure.UnsupportedArchive,
                    "ZIP64 map archives are not supported.");
                return false;
            }
            if (totalEntries > maximumEntries)
            {
                failure = Failure(MapArchiveFailure.TooManyEntries,
                    $"Map archive contains {totalEntries} entries; maximum is " +
                    $"{maximumEntries}.");
                return false;
            }
            if ((long)centralOffset + centralSize != endOffset)
            {
                failure = Failure(MapArchiveFailure.InvalidArchive,
                    "ZIP central-directory bounds are inconsistent.");
                return false;
            }

            int current = checked((int)centralOffset);
            for (int index = 0; index < totalEntries; index++)
            {
                if (current < 0 || current > endOffset - 46 ||
                    ReadUInt32LittleEndian(data, current) !=
                        CentralDirectoryHeaderSignature)
                {
                    failure = Failure(MapArchiveFailure.InvalidArchive,
                        "ZIP central-directory entry is missing or truncated.");
                    return false;
                }

                ushort flags = ReadUInt16LittleEndian(data, current + 8);
                if ((flags & 1) != 0)
                {
                    failure = Failure(MapArchiveFailure.EncryptedEntry,
                        "Encrypted map archive entries are not supported.");
                    return false;
                }
                uint crc32 = ReadUInt32LittleEndian(data, current + 16);
                uint compressedLength = ReadUInt32LittleEndian(data, current + 20);
                uint uncompressedLength = ReadUInt32LittleEndian(data, current + 24);
                ushort nameLength = ReadUInt16LittleEndian(data, current + 28);
                ushort extraLength = ReadUInt16LittleEndian(data, current + 30);
                ushort commentLength = ReadUInt16LittleEndian(data, current + 32);
                if (compressedLength == uint.MaxValue ||
                    uncompressedLength == uint.MaxValue)
                {
                    failure = Failure(MapArchiveFailure.UnsupportedArchive,
                        "ZIP64 map archive entries are not supported.");
                    return false;
                }

                long next = (long)current + 46 + nameLength + extraLength +
                    commentLength;
                if (next > endOffset)
                {
                    failure = Failure(MapArchiveFailure.InvalidArchive,
                        "ZIP central-directory entry exceeds its declared bounds.");
                    return false;
                }
                entries.Add(new CentralEntry(crc32, compressedLength,
                    uncompressedLength));
                current = (int)next;
            }
            if (current != endOffset)
            {
                failure = Failure(MapArchiveFailure.InvalidArchive,
                    "ZIP central directory contains undeclared trailing data.");
                return false;
            }
            return true;
        }

        private static uint UpdateCrc32(uint checksum, byte[] buffer, int count)
        {
            for (int index = 0; index < count; index++)
            {
                checksum = Crc32Table[(checksum ^ buffer[index]) & 0xFF] ^
                    (checksum >> 8);
            }
            return checksum;
        }

        private static uint[] CreateCrc32Table()
        {
            var table = new uint[256];
            for (uint index = 0; index < table.Length; index++)
            {
                uint value = index;
                for (int bit = 0; bit < 8; bit++)
                {
                    value = (value & 1) != 0
                        ? 0xEDB88320U ^ (value >> 1)
                        : value >> 1;
                }
                table[index] = value;
            }
            return table;
        }

        private readonly struct CentralEntry
        {
            public CentralEntry(uint crc32, uint compressedLength,
                uint uncompressedLength)
            {
                Crc32 = crc32;
                CompressedLength = compressedLength;
                UncompressedLength = uncompressedLength;
            }

            public uint Crc32 { get; }
            public uint CompressedLength { get; }
            public uint UncompressedLength { get; }
        }

        private static MapArchiveValidationResult Failure(MapArchiveFailure failure,
            string message, int entryCount = 0, long expandedBytes = 0) =>
            new MapArchiveValidationResult(failure, message, entryCount,
                expandedBytes);
    }
}
