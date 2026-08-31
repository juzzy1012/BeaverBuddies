using System.IO.Compression;
using TimberNet;

internal static class SessionStateTests
{
    public static IEnumerable<TestCase> Cases()
    {
        yield return TestCase.Sync("session-state", "reconnect transition table",
            TestReconnectTransitionTable);
        yield return TestCase.Sync("session-state", "reconnect exponential backoff",
            TestReconnectBackoff);
        yield return TestCase.Sync("session-state", "absolute deadline cannot be extended",
            TestAbsoluteDeadline);
        yield return TestCase.Sync("session-state", "generation and completion are one shot",
            TestGenerationAndCompletion);
        yield return TestCase.Sync("session-state", "concurrent completion has one winner",
            TestConcurrentCompletion);
        yield return TestCase.Sync("session-state", "reconnect randomized model",
            TestRandomReconnectModel);
        yield return TestCase.Sync("session-state", "monotonic clock contract",
            TestMonotonicClockContract);
        yield return TestCase.Sync("map-validation", "archive acceptance table",
            TestArchiveAcceptanceTable);
        yield return TestCase.Sync("map-validation", "archive path and duplicate guards",
            TestArchivePathGuards);
        yield return TestCase.Sync("map-validation", "archive resource limits",
            TestArchiveResourceLimits);
        yield return TestCase.Sync("map-validation", "archive corruption and content verification",
            TestArchiveCorruption);
        yield return TestCase.Sync("map-validation", "archive randomized valid corpus",
            TestRandomValidArchives);
        yield return TestCase.Sync("map-validation", "archive randomized hostile corpus",
            TestRandomHostileArchives);
        yield return TestCase.Sync("map-validation", "invalid validation options",
            TestInvalidValidationOptions);
        yield return TestCase.Sync("map-validation", "configured real map corpus",
            TestConfiguredRealMapCorpus);
    }

    private static void TestReconnectTransitionTable(TestContext context)
    {
        var clock = new FakeClock(1_000);
        var coordinator = CreateCoordinator(clock,
            absoluteMilliseconds: 10_000, initialMilliseconds: 100,
            maximumMilliseconds: 800);

        context.Equal(ReconnectPhase.Idle, coordinator.GetSnapshot().Phase,
            "new coordinator phase");
        long firstSession = coordinator.BeginSession(immediate: false);
        context.Equal(ReconnectPhase.WaitingToRetry,
            coordinator.GetSnapshot().Phase, "begin phase");
        context.False(coordinator.TryBeginAttempt(out _),
            "attempt cannot start before retry delay");

        clock.AdvanceMilliseconds(100);
        context.True(coordinator.TryBeginAttempt(out ReconnectAttempt first),
            "attempt starts at retry boundary");
        context.Equal(firstSession, first.SessionGeneration,
            "attempt session generation");
        context.Equal(ReconnectPhase.Connecting,
            coordinator.GetSnapshot().Phase, "connecting phase");
        context.True(coordinator.MarkConnected(first), "mark connected");
        context.Equal(ReconnectPhase.AwaitingCompletion,
            coordinator.GetSnapshot().Phase, "awaiting completion phase");
        context.True(coordinator.TryComplete(first), "first completion");
        context.Equal(ReconnectPhase.Completed,
            coordinator.GetSnapshot().Phase, "completed phase");
        context.False(coordinator.TryComplete(first), "duplicate completion");
        context.False(coordinator.FailAttempt(first), "failure after completion");
        context.False(coordinator.Cancel(), "completed session is terminal");

        long secondSession = coordinator.BeginSession(immediate: true);
        context.True(secondSession > firstSession, "session generation advances");
        context.False(coordinator.TryComplete(first),
            "old attempt cannot complete replacement session");
        context.True(coordinator.TryBeginAttempt(out ReconnectAttempt second),
            "replacement attempt starts immediately");
        context.True(coordinator.FailAttempt(second), "current attempt failure");
        ReconnectSnapshot failed = coordinator.GetSnapshot();
        context.Equal(ReconnectPhase.WaitingToRetry, failed.Phase,
            "failed attempt returns to waiting");
        context.Equal(1, failed.FailedAttempts, "failure count");
        context.False(coordinator.FailAttempt(second), "duplicate failure");

        clock.AdvanceMilliseconds(100);
        context.True(coordinator.TryBeginAttempt(out ReconnectAttempt third),
            "retry starts after failure delay");
        context.True(coordinator.MarkConnected(third), "retry connected");
        context.True(coordinator.LimitCurrentAttempt(third,
            TimeSpan.FromMilliseconds(50)), "attempt timeout accepted");
        clock.AdvanceMilliseconds(50);
        context.Equal(ReconnectPhase.WaitingToRetry,
            coordinator.GetSnapshot().Phase,
            "attempt timeout schedules another retry");
        context.Equal(2, coordinator.GetSnapshot().FailedAttempts,
            "attempt timeout counts as failure");

        context.True(coordinator.Cancel(), "active session cancellation");
        context.Equal(ReconnectPhase.Cancelled,
            coordinator.GetSnapshot().Phase, "cancelled phase");
        context.False(coordinator.Cancel(), "duplicate cancellation");
        context.False(coordinator.TryBeginAttempt(out _),
            "cancelled session cannot retry");
    }

    private static void TestReconnectBackoff(TestContext context)
    {
        var clock = new FakeClock(1_000);
        var coordinator = CreateCoordinator(clock,
            absoluteMilliseconds: 30_000, initialMilliseconds: 100,
            maximumMilliseconds: 800);
        coordinator.BeginSession(immediate: true);

        int[] expectedDelays = { 100, 200, 400, 800, 800, 800 };
        foreach (int expectedDelay in expectedDelays)
        {
            context.True(coordinator.TryBeginAttempt(out ReconnectAttempt attempt),
                "backoff attempt begins");
            long failureTime = clock.GetTimestamp();
            context.True(coordinator.FailAttempt(attempt),
                "backoff attempt fails");
            ReconnectSnapshot snapshot = coordinator.GetSnapshot();
            context.Equal(failureTime + expectedDelay,
                snapshot.NextAttemptTimestamp, "exponential retry timestamp");
            clock.AdvanceMilliseconds(expectedDelay - 1);
            context.False(coordinator.TryBeginAttempt(out _),
                "retry remains closed before boundary");
            clock.AdvanceMilliseconds(1);
        }
    }

    private static void TestAbsoluteDeadline(TestContext context)
    {
        var clock = new FakeClock(1_000);
        var coordinator = CreateCoordinator(clock,
            absoluteMilliseconds: 1_000, initialMilliseconds: 10,
            maximumMilliseconds: 100);
        coordinator.BeginSession(immediate: true);
        context.True(coordinator.TryBeginAttempt(out ReconnectAttempt attempt),
            "deadline attempt starts");
        context.True(coordinator.MarkConnected(attempt),
            "deadline attempt connects");

        ReconnectSnapshot initial = coordinator.GetSnapshot();
        context.True(coordinator.LimitCurrentAttempt(attempt,
            TimeSpan.FromDays(1)), "large transfer budget accepted");
        ReconnectSnapshot limited = coordinator.GetSnapshot();
        context.Equal(initial.AbsoluteDeadline, limited.AbsoluteDeadline,
            "absolute deadline immutable");
        context.Equal(initial.AbsoluteDeadline, limited.AttemptDeadline,
            "attempt budget clamped to absolute deadline");

        clock.AdvanceMilliseconds(999);
        context.Equal(ReconnectPhase.AwaitingCompletion,
            coordinator.GetSnapshot().Phase, "active just before deadline");
        clock.AdvanceMilliseconds(1);
        context.Equal(ReconnectPhase.TimedOut,
            coordinator.GetSnapshot().Phase, "timeout at exact deadline");
        context.False(coordinator.TryComplete(attempt),
            "completion after deadline rejected");
        context.False(coordinator.TryBeginAttempt(out _),
            "timeout is terminal");

        long replacement = coordinator.BeginSession(immediate: true);
        context.True(replacement > attempt.SessionGeneration,
            "new session starts after timeout");
        context.Equal(clock.GetTimestamp() + 1_000,
            coordinator.GetSnapshot().AbsoluteDeadline,
            "new session receives a fresh bounded deadline");
    }

    private static void TestGenerationAndCompletion(TestContext context)
    {
        var clock = new FakeClock(1_000);
        var coordinator = CreateCoordinator(clock, 5_000, 0, 100);
        coordinator.BeginSession(immediate: true);
        context.True(coordinator.TryBeginAttempt(out ReconnectAttempt first),
            "first generation starts");
        context.True(coordinator.FailAttempt(first), "first generation fails");
        context.True(coordinator.TryBeginAttempt(out ReconnectAttempt second),
            "second generation starts");
        context.True(second.ConnectionGeneration > first.ConnectionGeneration,
            "connection generation advances");

        context.False(coordinator.MarkConnected(first), "stale connected callback");
        context.False(coordinator.LimitCurrentAttempt(first,
            TimeSpan.FromSeconds(1)), "stale progress callback");
        context.False(coordinator.FailAttempt(first), "stale failure callback");
        context.False(coordinator.TryComplete(first), "stale map callback");
        context.Equal(ReconnectPhase.Connecting,
            coordinator.GetSnapshot().Phase,
            "stale callbacks do not mutate active attempt");

        context.True(coordinator.TryComplete(second), "current map completion");
        context.False(coordinator.TryComplete(second),
            "current map accepted exactly once");
    }

    private static void TestConcurrentCompletion(TestContext context)
    {
        var clock = new FakeClock(1_000);
        var coordinator = CreateCoordinator(clock, 5_000, 0, 100);
        coordinator.BeginSession(immediate: true);
        context.True(coordinator.TryBeginAttempt(out ReconnectAttempt attempt),
            "concurrent attempt starts");
        int winners = 0;
        Parallel.For(0, 256, _ =>
        {
            if (coordinator.TryComplete(attempt))
                Interlocked.Increment(ref winners);
        });
        context.Equal(1, winners, "exactly one concurrent completion winner");
        context.Equal(ReconnectPhase.Completed,
            coordinator.GetSnapshot().Phase, "concurrent completion phase");
    }

    private static void TestRandomReconnectModel(TestContext context)
    {
        var clock = new FakeClock(1_000);
        var coordinator = CreateCoordinator(clock, 2_000, 5, 80);
        long lastSession = 0;
        long lastConnection = 0;
        long absoluteDeadline = 0;
        ReconnectAttempt current = default;
        var staleAttempts = new List<ReconnectAttempt>();
        var completedSessions = new HashSet<long>();

        for (int step = 0; step < 25_000; step++)
        {
            switch (context.Random.Next(9))
            {
                case 0:
                    if (current.ConnectionGeneration != 0)
                        staleAttempts.Add(current);
                    lastSession = coordinator.BeginSession(
                        immediate: context.Random.Next(2) == 0);
                    absoluteDeadline = coordinator.GetSnapshot().AbsoluteDeadline;
                    current = default;
                    break;
                case 1:
                    if (coordinator.TryBeginAttempt(out ReconnectAttempt started))
                    {
                        if (current.ConnectionGeneration != 0)
                            staleAttempts.Add(current);
                        context.True(started.SessionGeneration == lastSession,
                            "random attempt belongs to active session");
                        context.True(started.ConnectionGeneration > lastConnection,
                            "random connection generation advances");
                        lastConnection = started.ConnectionGeneration;
                        current = started;
                    }
                    break;
                case 2:
                    coordinator.MarkConnected(current);
                    break;
                case 3:
                    coordinator.FailAttempt(current);
                    break;
                case 4:
                    bool completed = coordinator.TryComplete(current);
                    if (completed)
                    {
                        context.True(completedSessions.Add(current.SessionGeneration),
                            "random session completes only once");
                        staleAttempts.Add(current);
                    }
                    break;
                case 5:
                    if (current.ConnectionGeneration != 0)
                    {
                        coordinator.LimitCurrentAttempt(current,
                            TimeSpan.FromMilliseconds(context.Random.Next(1, 5_000)));
                    }
                    break;
                case 6:
                    coordinator.Cancel();
                    break;
                case 7:
                    clock.AdvanceMilliseconds(context.Random.Next(0, 101));
                    break;
                default:
                    if (staleAttempts.Count != 0)
                    {
                        ReconnectAttempt stale = staleAttempts[
                            context.Random.Next(staleAttempts.Count)];
                        context.False(coordinator.TryComplete(stale),
                            "random stale completion rejected");
                        context.False(coordinator.FailAttempt(stale),
                            "random stale failure rejected");
                    }
                    break;
            }

            ReconnectSnapshot snapshot = coordinator.GetSnapshot();
            if (snapshot.SessionGeneration == lastSession && lastSession != 0)
            {
                context.Equal(absoluteDeadline, snapshot.AbsoluteDeadline,
                    "random absolute deadline never moves");
                context.True(snapshot.AttemptDeadline <= snapshot.AbsoluteDeadline,
                    "random attempt deadline remains bounded");
                context.True(snapshot.NextAttemptTimestamp <= snapshot.AbsoluteDeadline,
                    "random retry remains bounded");
            }
            context.True(snapshot.FailedAttempts >= 0,
                "random failure count remains nonnegative");
        }
    }

    private static void TestMonotonicClockContract(TestContext context)
    {
        var clock = new FakeClock(1_000) { Timestamp = 100 };
        var coordinator = CreateCoordinator(clock, 1_000, 0, 10);
        coordinator.BeginSession(immediate: true);
        clock.Timestamp = 99;
        context.Throws<InvalidOperationException>(() => coordinator.GetSnapshot(),
            "backwards clock rejected");

        context.Throws<ArgumentOutOfRangeException>(() =>
            new ReconnectCoordinator(new FakeClock(0),
                new ReconnectPolicy(TimeSpan.FromSeconds(1), TimeSpan.Zero,
                    TimeSpan.Zero)), "zero clock frequency rejected");
        context.Throws<ArgumentOutOfRangeException>(() =>
            new ReconnectPolicy(TimeSpan.Zero, TimeSpan.Zero, TimeSpan.Zero),
            "zero absolute timeout rejected");
        context.Throws<ArgumentOutOfRangeException>(() =>
            new ReconnectPolicy(TimeSpan.FromSeconds(1),
                TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(1)),
            "maximum delay below initial rejected");
    }

    private static void TestArchiveAcceptanceTable(TestContext context)
    {
        var cases = new (string Name, byte[]? Data, MapArchiveFailure Failure)[]
        {
            ("null", null, MapArchiveFailure.MissingData),
            ("empty", Array.Empty<byte>(), MapArchiveFailure.ArchiveTooSmall),
            ("short", new byte[] { 0x50, 0x4B, 0x03 },
                MapArchiveFailure.ArchiveTooSmall),
            ("wrong signature", new byte[] { 1, 2, 3, 4 },
                MapArchiveFailure.InvalidSignature),
            ("local header only", new byte[] { 0x50, 0x4B, 0x03, 0x04 },
                MapArchiveFailure.InvalidArchive),
            ("directory only", CreateZip(("folder/", Array.Empty<byte>())),
                MapArchiveFailure.EmptyArchive),
        };

        foreach (var test in cases)
        {
            MapArchiveValidationResult result = MapArchiveValidator.Validate(test.Data);
            context.False(result.IsValid, test.Name + " rejected");
            context.Equal(test.Failure, result.Failure, test.Name + " failure");
            context.True(!string.IsNullOrWhiteSpace(result.Message),
                test.Name + " error message");
        }

        byte[] valid = CreateZip(("world.json", new byte[] { 1, 2, 3 }),
            ("folder/data.bin", Enumerable.Range(0, 256)
                .Select(value => (byte)value).ToArray()),
            ("empty.dat", Array.Empty<byte>()));
        MapArchiveValidationResult accepted = MapArchiveValidator.Validate(valid);
        context.True(accepted.IsValid, "valid archive accepted");
        context.Equal(MapArchiveFailure.None, accepted.Failure,
            "valid archive failure code");
        context.Equal(3, accepted.EntryCount, "valid archive entry count");
        context.Equal(259L, accepted.ExpandedBytes,
            "valid archive expanded bytes");
        context.True(MapArchiveValidator.TryValidate(valid, out string error),
            "TryValidate accepts valid archive");
        context.Equal(string.Empty, error, "valid archive error is empty");

        byte[] encrypted = (byte[])valid.Clone();
        int centralHeader = FindSignature(encrypted, 0x02014B50);
        encrypted[centralHeader + 8] |= 1;
        context.Equal(MapArchiveFailure.EncryptedEntry,
            MapArchiveValidator.Validate(encrypted).Failure,
            "encrypted entry rejected before extraction");

        byte[] multiDisk = (byte[])valid.Clone();
        int endHeader = FindSignature(multiDisk, 0x06054B50, fromEnd: true);
        multiDisk[endHeader + 4] = 1;
        context.Equal(MapArchiveFailure.UnsupportedArchive,
            MapArchiveValidator.Validate(multiDisk).Failure,
            "multi-disk archive rejected");

        byte[] zip64 = (byte[])valid.Clone();
        zip64[endHeader + 10] = 0xFF;
        zip64[endHeader + 11] = 0xFF;
        context.Equal(MapArchiveFailure.UnsupportedArchive,
            MapArchiveValidator.Validate(zip64).Failure,
            "ZIP64 sentinel rejected");
    }

    private static void TestArchivePathGuards(TestContext context)
    {
        string[] unsafePaths =
        {
            "../world.json",
            "folder/../../world.json",
            "/absolute/world.json",
            "\\absolute\\world.json",
            "C:/world.json",
            "folder\\..\\world.json",
            "bad\0name.json",
        };
        foreach (string path in unsafePaths)
        {
            MapArchiveValidationResult result = MapArchiveValidator.Validate(
                CreateZip((path, new byte[] { 1 })));
            context.Equal(MapArchiveFailure.InvalidEntryPath, result.Failure,
                "unsafe path " + path);
        }

        byte[] duplicate = CreateZip(("World.json", new byte[] { 1 }),
            ("world.json", new byte[] { 2 }));
        context.Equal(MapArchiveFailure.DuplicateEntry,
            MapArchiveValidator.Validate(duplicate).Failure,
            "case-insensitive duplicate rejected");

        byte[] longPath = CreateZip((new string('a', 40), new byte[] { 1 }));
        var pathOptions = new MapArchiveValidationOptions
        {
            MaximumEntryPathLength = 32,
        };
        context.Equal(MapArchiveFailure.InvalidEntryPath,
            MapArchiveValidator.Validate(longPath, pathOptions).Failure,
            "long entry path rejected");
    }

    private static void TestArchiveResourceLimits(TestContext context)
    {
        byte[] valid = CreateZip(("a", new byte[20]), ("b", new byte[30]));
        var exactArchive = new MapArchiveValidationOptions
        {
            MaximumArchiveBytes = valid.Length,
        };
        context.True(MapArchiveValidator.Validate(valid, exactArchive).IsValid,
            "archive accepted at exact byte limit");
        exactArchive.MaximumArchiveBytes = valid.Length - 1;
        context.Equal(MapArchiveFailure.ArchiveTooLarge,
            MapArchiveValidator.Validate(valid, exactArchive).Failure,
            "archive rejected above byte limit");

        var entries = new MapArchiveValidationOptions { MaximumEntries = 1 };
        context.Equal(MapArchiveFailure.TooManyEntries,
            MapArchiveValidator.Validate(valid, entries).Failure,
            "entry count bounded");

        var single = new MapArchiveValidationOptions { MaximumEntryBytes = 19 };
        context.Equal(MapArchiveFailure.EntryTooLarge,
            MapArchiveValidator.Validate(valid, single).Failure,
            "single entry length bounded");

        var total = new MapArchiveValidationOptions { MaximumExpandedBytes = 49 };
        context.Equal(MapArchiveFailure.ExpandedArchiveTooLarge,
            MapArchiveValidator.Validate(valid, total).Failure,
            "total expansion bounded");

        byte[] compressible = CreateZip(("zeros", new byte[100_000]));
        var ratio = new MapArchiveValidationOptions
        {
            MaximumCompressionRatio = 2,
        };
        context.Equal(MapArchiveFailure.CompressionRatioExceeded,
            MapArchiveValidator.Validate(compressible, ratio).Failure,
            "compression ratio bounded");
    }

    private static void TestArchiveCorruption(TestContext context)
    {
        byte[] valid = CreateZipWithCompression(CompressionLevel.Optimal,
            ("world.bin", Enumerable.Range(0, 512)
                .Select(value => (byte)value).ToArray()));
        byte[] damagedContent = (byte[])valid.Clone();
        int contentOffset = FirstEntryContentOffset(damagedContent);
        damagedContent[contentOffset + 10] ^= 0x5A;
        MapArchiveValidationResult damaged =
            MapArchiveValidator.Validate(damagedContent);
        context.False(damaged.IsValid,
            "content damage detected by full entry verification");
        context.True(damaged.Failure == MapArchiveFailure.ChecksumMismatch ||
            damaged.Failure == MapArchiveFailure.EntryReadFailed ||
            damaged.Failure == MapArchiveFailure.EntryLengthMismatch ||
            damaged.Failure == MapArchiveFailure.InvalidArchive,
            "content damage has corruption failure");

        byte[] truncated = valid.Take(valid.Length - 12).ToArray();
        context.Equal(MapArchiveFailure.InvalidArchive,
            MapArchiveValidator.Validate(truncated).Failure,
            "truncated central directory rejected");

        byte[] invalidCentralDirectory = (byte[])valid.Clone();
        invalidCentralDirectory[^1] ^= 0xFF;
        context.False(MapArchiveValidator.Validate(invalidCentralDirectory).IsValid,
            "central-directory corruption rejected");
    }

    private static void TestRandomValidArchives(TestContext context)
    {
        for (int archiveIndex = 0; archiveIndex < 250; archiveIndex++)
        {
            int entryCount = context.Random.Next(1, 12);
            var entries = new List<(string Name, byte[] Data)>();
            long expectedBytes = 0;
            for (int entryIndex = 0; entryIndex < entryCount; entryIndex++)
            {
                byte[] data = new byte[context.Random.Next(0, 4_096)];
                context.Random.NextBytes(data);
                expectedBytes += data.Length;
                entries.Add(($"folder-{archiveIndex}/entry-{entryIndex}.bin", data));
            }

            byte[] archive = CreateZip(entries.ToArray());
            MapArchiveValidationResult result = MapArchiveValidator.Validate(archive);
            context.True(result.IsValid,
                $"random valid archive {archiveIndex}: {result.Message}");
            context.Equal(entryCount, result.EntryCount,
                "random valid entry count");
            context.Equal(expectedBytes, result.ExpandedBytes,
                "random valid expanded length");
        }
    }

    private static void TestRandomHostileArchives(TestContext context)
    {
        for (int index = 0; index < 5_000; index++)
        {
            byte[] bytes = new byte[context.Random.Next(4, 2_048)];
            context.Random.NextBytes(bytes);
            bytes[0] = 0x50;
            bytes[1] = 0x4B;
            bytes[2] = 0x03;
            bytes[3] = 0x04;
            MapArchiveValidationResult result = MapArchiveValidator.Validate(bytes);
            context.False(result.IsValid,
                "random hostile bytes must not be accepted");
            context.True(result.Failure != MapArchiveFailure.None,
                "random hostile bytes return failure code");
        }
    }

    private static void TestInvalidValidationOptions(TestContext context)
    {
        byte[] valid = CreateZip(("world", new byte[] { 1 }));
        var invalidOptions = new MapArchiveValidationOptions[]
        {
            new MapArchiveValidationOptions { MaximumArchiveBytes = 0 },
            new MapArchiveValidationOptions { MaximumEntries = 0 },
            new MapArchiveValidationOptions { MaximumEntryBytes = -1 },
            new MapArchiveValidationOptions { MaximumExpandedBytes = -1 },
            new MapArchiveValidationOptions { MaximumCompressionRatio = 0 },
            new MapArchiveValidationOptions { MaximumCompressionRatio = double.NaN },
            new MapArchiveValidationOptions { MaximumEntryPathLength = 0 },
        };
        foreach (MapArchiveValidationOptions options in invalidOptions)
        {
            context.Throws<ArgumentOutOfRangeException>(() =>
                MapArchiveValidator.Validate(valid, options),
                "invalid map validation option rejected");
        }
    }

    private static void TestConfiguredRealMapCorpus(TestContext context)
    {
        const string Variable = "BEAVERBUDDIES_MAP_CORPUS";
        string? configured = Environment.GetEnvironmentVariable(Variable);
        if (string.IsNullOrWhiteSpace(configured))
            return;

        var files = new List<string>();
        foreach (string candidate in configured.Split(Path.PathSeparator,
            StringSplitOptions.RemoveEmptyEntries))
        {
            if (File.Exists(candidate))
            {
                files.Add(candidate);
            }
            else if (Directory.Exists(candidate))
            {
                files.AddRange(Directory.EnumerateFiles(candidate, "*.timber",
                    SearchOption.AllDirectories));
            }
            else
            {
                throw new InvalidOperationException(
                    $"{Variable} path does not exist: {candidate}");
            }
        }
        context.True(files.Count > 0,
            "configured map corpus contains at least one .timber file");

        foreach (string file in files)
        {
            byte[] data = File.ReadAllBytes(file);
            MapArchiveValidationResult result = MapArchiveValidator.Validate(data);
            context.True(result.IsValid,
                $"real map '{file}' passes validation: {result.Message}");
        }
    }

    private static ReconnectCoordinator CreateCoordinator(FakeClock clock,
        int absoluteMilliseconds, int initialMilliseconds, int maximumMilliseconds) =>
        new ReconnectCoordinator(clock, new ReconnectPolicy(
            TimeSpan.FromMilliseconds(absoluteMilliseconds),
            TimeSpan.FromMilliseconds(initialMilliseconds),
            TimeSpan.FromMilliseconds(maximumMilliseconds)));

    private static byte[] CreateZip(params (string Name, byte[] Data)[] entries) =>
        CreateZipWithCompression(CompressionLevel.Optimal, entries);

    private static byte[] CreateZipWithCompression(CompressionLevel compression,
        params (string Name, byte[] Data)[] entries)
    {
        using var output = new MemoryStream();
        using (var archive = new ZipArchive(output, ZipArchiveMode.Create,
            leaveOpen: true))
        {
            foreach ((string name, byte[] data) in entries)
            {
                ZipArchiveEntry entry = archive.CreateEntry(name, compression);
                if (name.EndsWith("/", StringComparison.Ordinal) ||
                    name.EndsWith("\\", StringComparison.Ordinal))
                {
                    continue;
                }
                using Stream stream = entry.Open();
                stream.Write(data, 0, data.Length);
            }
        }
        return output.ToArray();
    }

    private static int FirstEntryContentOffset(byte[] archive)
    {
        int nameLength = archive[26] | archive[27] << 8;
        int extraLength = archive[28] | archive[29] << 8;
        return 30 + nameLength + extraLength;
    }

    private static int FindSignature(byte[] data, uint signature,
        bool fromEnd = false)
    {
        if (fromEnd)
        {
            for (int offset = data.Length - 4; offset >= 0; offset--)
            {
                if (ReadUInt32(data, offset) == signature)
                    return offset;
            }
        }
        else
        {
            for (int offset = 0; offset <= data.Length - 4; offset++)
            {
                if (ReadUInt32(data, offset) == signature)
                    return offset;
            }
        }
        throw new InvalidOperationException(
            $"ZIP signature 0x{signature:X8} was not found.");
    }

    private static uint ReadUInt32(byte[] data, int offset) =>
        (uint)(data[offset] | data[offset + 1] << 8 |
            data[offset + 2] << 16 | data[offset + 3] << 24);

    private sealed class FakeClock : IMonotonicClock
    {
        public FakeClock(long frequency) => Frequency = frequency;
        public long Timestamp { get; set; }
        public long Frequency { get; }
        public long GetTimestamp() => Timestamp;
        public void AdvanceMilliseconds(int milliseconds) =>
            Timestamp += (long)Math.Ceiling(milliseconds / 1_000d * Frequency);
    }
}
