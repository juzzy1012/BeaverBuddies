using System.Collections.Concurrent;
using System.Diagnostics;

internal sealed class TestCase
{
    public TestCase(string category, string name, Func<TestContext, Task> body)
    {
        Category = category;
        Name = name;
        Body = body;
    }

    public string Category { get; }
    public string Name { get; }
    public Func<TestContext, Task> Body { get; }

    public static TestCase Sync(string category, string name, Action<TestContext> body) =>
        new TestCase(category, name, context =>
        {
            body(context);
            return Task.CompletedTask;
        });
}

internal sealed class TestContext
{
    private readonly CancellationTokenSource timeoutSource;

    public TestContext(int seed, TimeSpan timeout)
    {
        Seed = seed;
        Random = new Random(seed);
        timeoutSource = new CancellationTokenSource(timeout);
    }

    public int Seed { get; }
    public Random Random { get; }
    public CancellationToken CancellationToken => timeoutSource.Token;

    public void Equal<T>(T expected, T actual, string? description = null)
    {
        if (!EqualityComparer<T>.Default.Equals(expected, actual))
        {
            throw new InvalidOperationException(
                $"{description ?? "values differ"}: expected <{expected}>, actual <{actual}> (seed {Seed}).");
        }
    }

    public void NotEqual<T>(T notExpected, T actual, string? description = null)
    {
        if (EqualityComparer<T>.Default.Equals(notExpected, actual))
        {
            throw new InvalidOperationException(
                $"{description ?? "values unexpectedly match"}: both were <{actual}> (seed {Seed}).");
        }
    }

    public void True(bool condition, string description)
    {
        if (!condition)
            throw new InvalidOperationException($"{description} (seed {Seed}).");
    }

    public void False(bool condition, string description) => True(!condition, description);

    public TException Throws<TException>(Action action, string? description = null)
        where TException : Exception
    {
        try
        {
            action();
        }
        catch (TException exception)
        {
            return exception;
        }
        catch (Exception exception)
        {
            throw new InvalidOperationException(
                $"{description ?? "exception type"}: expected {typeof(TException).Name}, " +
                $"actual {exception.GetType().Name} (seed {Seed}).", exception);
        }

        throw new InvalidOperationException(
            $"{description ?? "exception"}: expected {typeof(TException).Name} (seed {Seed}).");
    }

    public async Task<TException> ThrowsAsync<TException>(Func<Task> action, string? description = null)
        where TException : Exception
    {
        try
        {
            await action().ConfigureAwait(false);
        }
        catch (TException exception)
        {
            return exception;
        }
        catch (Exception exception)
        {
            throw new InvalidOperationException(
                $"{description ?? "exception type"}: expected {typeof(TException).Name}, " +
                $"actual {exception.GetType().Name} (seed {Seed}).", exception);
        }

        throw new InvalidOperationException(
            $"{description ?? "exception"}: expected {typeof(TException).Name} (seed {Seed}).");
    }

    public void SequenceEqual<T>(IEnumerable<T> expected, IEnumerable<T> actual,
        string? description = null)
    {
        T[] expectedArray = expected.ToArray();
        T[] actualArray = actual.ToArray();
        if (!expectedArray.SequenceEqual(actualArray))
        {
            throw new InvalidOperationException(
                $"{description ?? "sequences differ"}: expected [{string.Join(", ", expectedArray)}], " +
                $"actual [{string.Join(", ", actualArray)}] (seed {Seed}).");
        }
    }

    public void Eventually(Func<bool> condition, string description,
        Action? pump = null, TimeSpan? timeout = null)
    {
        var stopwatch = Stopwatch.StartNew();
        TimeSpan limit = timeout ?? TimeSpan.FromSeconds(5);
        while (!condition())
        {
            CancellationToken.ThrowIfCancellationRequested();
            if (stopwatch.Elapsed >= limit)
            {
                throw new TimeoutException($"{description} (seed {Seed}).");
            }
            pump?.Invoke();
            Thread.Yield();
        }
    }
}

internal static class TestRunner
{
    public static int Run(string[] args, IEnumerable<TestCase> cases)
    {
        RunnerOptions options;
        try
        {
            options = RunnerOptions.Parse(args);
        }
        catch (Exception exception)
        {
            Console.Error.WriteLine($"Invalid test arguments: {exception.Message}");
            return 2;
        }

        List<TestCase> selected = cases
            .Where(test => options.Filter == null ||
                $"{test.Category}/{test.Name}".Contains(options.Filter,
                    StringComparison.OrdinalIgnoreCase))
            .ToList();

        if (options.List)
        {
            selected.ForEach(test => Console.WriteLine($"{test.Category}/{test.Name}"));
            return 0;
        }
        if (selected.Count == 0)
        {
            Console.Error.WriteLine("No tests matched the requested filter.");
            return 2;
        }

        var failures = new ConcurrentQueue<string>();
        int passed = 0;
        int total = selected.Count * options.Repeat;
        Stopwatch suiteTimer = Stopwatch.StartNew();
        Console.WriteLine(
            $"Running {selected.Count} tests x {options.Repeat} repeat(s); base seed {options.Seed}; " +
            $"timeout {options.Timeout.TotalSeconds:0.###}s.");

        for (int repeat = 0; repeat < options.Repeat; repeat++)
        {
            int repeatSeed = unchecked(options.Seed + repeat * 7919);
            List<TestCase> iteration = selected.ToList();
            if (options.Shuffle)
                Shuffle(iteration, new Random(repeatSeed));

            for (int index = 0; index < iteration.Count; index++)
            {
                TestCase test = iteration[index];
                int caseSeed = unchecked(repeatSeed + StableHash(test.Category + "/" + test.Name));
                var context = new TestContext(caseSeed, options.Timeout);
                Stopwatch timer = Stopwatch.StartNew();
                try
                {
                    test.Body(context).WaitAsync(options.Timeout).GetAwaiter().GetResult();
                    Interlocked.Increment(ref passed);
                    Console.WriteLine(
                        $"PASS [{repeat + 1}/{options.Repeat}] {test.Category}/{test.Name} " +
                        $"({timer.Elapsed.TotalMilliseconds:0} ms, seed {caseSeed})");
                }
                catch (Exception exception)
                {
                    Exception actual = exception is AggregateException aggregate
                        ? aggregate.Flatten().InnerExceptions[0]
                        : exception;
                    string failure =
                        $"FAIL [{repeat + 1}/{options.Repeat}] {test.Category}/{test.Name} " +
                        $"(seed {caseSeed}): {actual}";
                    failures.Enqueue(failure);
                    Console.Error.WriteLine(failure);
                    if (options.FailFast)
                        return 1;
                }
            }
        }

        Console.WriteLine(
            $"Completed {total} executions in {suiteTimer.Elapsed.TotalSeconds:0.00}s: " +
            $"{passed} passed, {failures.Count} failed.");
        return failures.IsEmpty ? 0 : 1;
    }

    private static void Shuffle<T>(IList<T> items, Random random)
    {
        for (int index = items.Count - 1; index > 0; index--)
        {
            int other = random.Next(index + 1);
            (items[index], items[other]) = (items[other], items[index]);
        }
    }

    private static int StableHash(string value)
    {
        unchecked
        {
            int hash = 17;
            foreach (char character in value)
                hash = hash * 31 + character;
            return hash;
        }
    }

    private sealed class RunnerOptions
    {
        public int Repeat { get; private set; } = 1;
        public int Seed { get; private set; } = 0x0B_EA_7E;
        public TimeSpan Timeout { get; private set; } = TimeSpan.FromSeconds(15);
        public string? Filter { get; private set; }
        public bool List { get; private set; }
        public bool Shuffle { get; private set; } = true;
        public bool FailFast { get; private set; }

        public static RunnerOptions Parse(string[] args)
        {
            var options = new RunnerOptions();
            for (int index = 0; index < args.Length; index++)
            {
                switch (args[index])
                {
                    case "--repeat":
                        options.Repeat = PositiveInt(Next(args, ref index), "repeat");
                        break;
                    case "--seed":
                        options.Seed = int.Parse(Next(args, ref index));
                        break;
                    case "--timeout-seconds":
                        options.Timeout = TimeSpan.FromSeconds(
                            PositiveDouble(Next(args, ref index), "timeout"));
                        break;
                    case "--filter":
                        options.Filter = Next(args, ref index);
                        break;
                    case "--list":
                        options.List = true;
                        break;
                    case "--ordered":
                        options.Shuffle = false;
                        break;
                    case "--fail-fast":
                        options.FailFast = true;
                        break;
                    default:
                        throw new ArgumentException($"Unknown option '{args[index]}'.");
                }
            }
            return options;
        }

        private static string Next(string[] args, ref int index)
        {
            if (++index >= args.Length)
                throw new ArgumentException("Missing option value.");
            return args[index];
        }

        private static int PositiveInt(string value, string name)
        {
            int parsed = int.Parse(value);
            if (parsed <= 0)
                throw new ArgumentOutOfRangeException(name);
            return parsed;
        }

        private static double PositiveDouble(string value, string name)
        {
            double parsed = double.Parse(value,
                System.Globalization.CultureInfo.InvariantCulture);
            if (!(parsed > 0) || double.IsInfinity(parsed) || double.IsNaN(parsed))
                throw new ArgumentOutOfRangeException(name);
            return parsed;
        }
    }
}
