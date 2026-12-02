using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Toolchains.InProcess.Emit;
using System.Text;
using NewLife.Caching;
using QuickRedis;
using SharpRedis;
using StackExchange.Redis;
using SharpRedisClient = SharpRedis.Redis;

// FreeRedis 包内程序集未标记 optimized；BDN 的优化校验会连带把它算进来。
// 沿用 QuickJob 基准的家规：只关优化校验，并固定 15 预热 + 40 迭代（10 迭代那轮实测会把
// SharpRedis 并发报偏 31%，样本量不够时名次都会变）。InProcess 会共享进程与 GC，
// 分配绝对值含后台线程噪声，跨库对比只认同一次运行内的相对值。
var config = ManualConfig.CreateMinimumViable()
    .AddDiagnoser(MemoryDiagnoser.Default)
    .AddJob(Job.Default
        .WithIterationCount(40)
        .WithWarmupCount(15)
        .WithToolchain(InProcessEmitToolchain.From(InProcessEmitSettings.Default)))
    .WithOptions(ConfigOptions.DisableOptimizationsValidator);

BenchmarkSwitcher.FromAssembly(typeof(ClientBenchmarks).Assembly).Run(args, config);

[MemoryDiagnoser]
public class ClientBenchmarks
{
    /// <summary>
    /// BenchmarkDotNet 0.16 要求：为异步基准提供可取消令牌，支持基准运行被取消。
    /// </summary>
    [BenchmarkCancellation]
    public CancellationToken BenchmarkCancellationToken { get; set; }

    private QuickRedisClient? _quick;
    private FreeRedis.RedisClient? _free;
    private SharpRedisClient? _sharp;
    private ConnectionMultiplexer? _se;
    private IDatabase? _seDb;
    private FullRedis? _newlife;

    [GlobalSetup]
    public async Task SetupAsync()
    {
        string cs = Environment.GetEnvironmentVariable("QUICKREDIS_BENCH_CONNECTION")
                    ?? "127.0.0.1:6379,defaultDatabase=12";
        RedisEndPoint target = RedisEndPoint.Parse(cs);
        _quick = QuickRedisClient.Standalone(cs);
        _free = new FreeRedis.RedisClient(cs);
        // SharpRedis/NewLife 的默认目标也从同一个连接串派生；否则只改 QUICKREDIS_BENCH_CONNECTION 时，
        // 这两家仍打本机 db12，五方根本不在同一实例/库。
        _sharp = SharpRedisClient.UseStandalone(
            Environment.GetEnvironmentVariable("SHARPREDIS_BENCH_CONNECTION")
            ?? BuildSharpRedisConnection(target));
        _se = await ConnectionMultiplexer.ConnectAsync(cs);
        _seDb = _se.GetDatabase();
        // NewLife 默认 FullPipeline=false：管道只覆盖写，Get 不入队会让 StopPipeline 永久等待。
        _newlife = FullRedis.Create(
            Environment.GetEnvironmentVariable("NEWLIFE_BENCH_CONNECTION")
            ?? BuildNewLifeConnection(target));
        _newlife.FullPipeline = true;
        await _quick.PingAsync();

        // 先写入探针，再由五方各读一次：连接串/库序号配错时当场失败，而不是拿两份不同服务器的数字对比。
        await _quick.SetAsync("bench:probe", "1");
        try
        {
            if (await _free.GetAsync("bench:probe") != "1"
                || (await _sharp.String.GetAsync("bench:probe")).ToString() != "1"
                || (long)await _seDb.StringGetAsync("bench:probe") != 1
                || _newlife.Get<string>("bench:probe") != "1")
            {
                throw new InvalidOperationException("五方基准目标不一致：探针键未在全部客户端读到 1");
            }
        }
        finally
        {
            await _quick.DelAsync("bench:probe");
        }

        // GET 基准不能依赖 BDN 的执行顺序：先 seed，避免有的 case 读到 nil、有的读到 "123"。
        await _quick.SetAsync("bench:key", "123");
    }

    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        if (_quick is not null)
        {
            await _quick.DelAsync("bench:key");
            await _quick.DisposeAsync();
        }

        _free?.Dispose();
        _sharp?.Dispose();
        _se?.Dispose();
        _newlife?.Dispose();
    }

    private static string BuildSharpRedisConnection(RedisEndPoint target)
    {
        var sb = new StringBuilder($"host={target.Host},port={target.Port},database={target.Database}");
        if (!string.IsNullOrEmpty(target.User))
        {
            sb.Append($",user={target.User}");
        }

        if (!string.IsNullOrEmpty(target.Password))
        {
            sb.Append($",password={target.Password}");
        }

        return sb.ToString();
    }

    private static string BuildNewLifeConnection(RedisEndPoint target)
    {
        var sb = new StringBuilder($"server={target.Host}:{target.Port};db={target.Database}");
        if (!string.IsNullOrEmpty(target.User))
        {
            sb.Append($";username={target.User}");
        }

        if (!string.IsNullOrEmpty(target.Password))
        {
            sb.Append($";password={target.Password}");
        }

        return sb.ToString();
    }

    [Benchmark(Baseline = true)]
    public async Task<long> FreeRedis_GetAsync() => long.TryParse(await _free!.GetAsync("bench:key"), out long v) ? v : 0;

    [Benchmark]
    public async Task<long> QuickRedis_GetAsync() => (await _quick!.GetAsync("bench:key")).ToInt64();

    [Benchmark]
    public async Task SharpRedis_GetAsync() => await _sharp!.String.GetAsync("bench:key");

    [Benchmark]
    public async Task<bool> QuickRedis_PingAsync() => await _quick!.PingAsync(BenchmarkCancellationToken);

    [Benchmark]
    public async Task FreeRedis_SetAsync() => await _free!.SetAsync("bench:key", "123");

    [Benchmark]
    public long FreeRedis_GetSync() => long.TryParse(_free!.Get("bench:key"), out long v) ? v : 0;

    [Benchmark]
    public void FreeRedis_SetSync() => _free!.Set("bench:key", "123");

    [Benchmark]
    public async Task QuickRedis_SetAsync() => await _quick!.SetAsync("bench:key", "123");

    [Benchmark]
    public async Task SharpRedis_SetAsync() => await _sharp!.String.SetAsync("bench:key", "123");

    // 各库惯用 API：SE.Redis 主打 async（其同步 API 是 sync-over-async）；NewLife 仅有同步 API。
    // SE 的 RedisValue 有直接的 (long) 转换；先转 string 再解析会白送一次字符串分配，
    // 而 GET 又是全表基线，等于让对手用非惯用写法。
    [Benchmark]
    public async Task<long> StackExchange_GetAsync() => (long)await _seDb!.StringGetAsync("bench:key");

    [Benchmark]
    public long StackExchange_GetSync() => (long)_seDb!.StringGet("bench:key");

    [Benchmark]
    public long NewLife_GetSync() => _newlife!.Get<string>("bench:key")?.Length ?? 0;

    [Benchmark]
    public async Task<bool> StackExchange_SetAsync() => await _seDb!.StringSetAsync("bench:key", "123");

    [Benchmark]
    public bool NewLife_SetSync()
    {
        _newlife!.Set("bench:key", "123");
        return true;
    }

    // 与异步 GET 做同样多的活（解析到 long），否则“同步更快”里混着少做一次解析的便宜。
    [Benchmark]
    public long QuickRedis_SyncGet() => _quick!.Sync.Get("bench:key").ToInt64();

    [Benchmark]
    public bool QuickRedis_SyncSet() => _quick!.Sync.Set("bench:key", "123");

    // 复用异步管道同一份静态命令，避免每轮重新分配 100 个数组把同步管道的 Alloc 抬高。
    [Benchmark]
    public QuickRedis.RedisResult[] QuickRedis_SyncPipeline100() =>
        _quick!.Sync.Pipeline(PipelineCommands);

    private const int Concurrency = 32;

    // 统一把 ValueTask/Task 归一成 Task；不能让 QuickRedis/SharpRedis 用 async lambda 多包一层状态机，
    // 而 FreeRedis/SE 直接返回 Task——那会把并发场景的分配和延迟算到库头上。
    private static Task AsTask<T>(ValueTask<T> task) => task.AsTask();

    private static Task AsTask<T>(Task<T> task) => task;

    [Benchmark]
    public Task QuickRedis_ConcurrentGet32() =>
        Task.WhenAll(Enumerable.Range(0, Concurrency).Select(_ => AsTask(_quick!.GetAsync("bench:key"))));

    [Benchmark]
    public Task FreeRedis_ConcurrentGet32() =>
        Task.WhenAll(Enumerable.Range(0, Concurrency).Select(_ => _free!.GetAsync("bench:key")));

    [Benchmark]
    public Task SharpRedis_ConcurrentGet32() =>
        Task.WhenAll(Enumerable.Range(0, Concurrency).Select(_ => AsTask(_sharp!.String.GetAsync("bench:key"))));

    [Benchmark]
    public Task StackExchange_ConcurrentGet32() =>
        Task.WhenAll(Enumerable.Range(0, Concurrency).Select(_ => _seDb!.StringGetAsync("bench:key")));

    // NewLife 仅同步 API：Task.Run 驱动连接池并发（同步客户端的现实用法）。
    [Benchmark]
    public async Task NewLife_ConcurrentGet32()
    {
        await Task.WhenAll(Enumerable.Range(0, Concurrency).Select(_ => Task.Run(() => _newlife!.Get<string>("bench:key"))));
    }

    private static readonly string[][] PipelineCommands =
        Enumerable.Range(0, 100).Select(_ => new[] { "GET", "bench:key" }).ToArray();

    [Benchmark]
    public async Task QuickRedis_Pipeline100() => await _quick!.PipelineAsync(PipelineCommands);

    [Benchmark]
    public int FreeRedis_Pipeline100()
    {
        using var pipe = _free!.StartPipe();
        for (int i = 0; i < PipelineCommands.Length; i++)
        {
            _ = pipe.Get("bench:key");
        }

        return pipe.EndPipe().Length;
    }

    [Benchmark]
    public async Task SharpRedis_Pipeline100()
    {
        using var pipe = _sharp!.StartPipelining();
        for (int i = 0; i < PipelineCommands.Length; i++)
        {
            _ = pipe.String.Get("bench:key");
        }

        await pipe.ExecutePipeliningAsync();
    }

    [Benchmark]
    public async Task StackExchange_AutoBatch100()
    {
        // SE 的自动攒批：并发发起，由多路复用合并写；显式批处理另见 StackExchange_Batch100。
        var tasks = new Task<StackExchange.Redis.RedisValue>[PipelineCommands.Length];
        for (int i = 0; i < tasks.Length; i++)
        {
            tasks[i] = _seDb!.StringGetAsync("bench:key");
        }

        await Task.WhenAll(tasks);
    }

    [Benchmark]
    public async Task StackExchange_Batch100()
    {
        // CreateBatch 是 SE 的显式批处理 API；与 AutoBatch 的并发调用不是一回事。
        IBatch batch = _seDb!.CreateBatch();
        var tasks = new Task<StackExchange.Redis.RedisValue>[PipelineCommands.Length];
        for (int i = 0; i < tasks.Length; i++)
        {
            tasks[i] = batch.StringGetAsync("bench:key");
        }

        batch.Execute();
        await Task.WhenAll(tasks);
    }

    [Benchmark]
    public long NewLife_Pipeline100()
    {
        _newlife!.StartPipeline();
        for (int i = 0; i < PipelineCommands.Length; i++)
        {
            _ = _newlife.Get<string>("bench:key");
        }

        var results = _newlife.StopPipeline(true);
        return results is System.Collections.ICollection collection ? collection.Count : 0;
    }
}

[MemoryDiagnoser]
public class LockBenchmarks
{
    private const string LockKey = "bench:lock";
    private static readonly byte[] NoopScriptBytes = Encoding.UTF8.GetBytes("return 1");

    [BenchmarkCancellation]
    public CancellationToken BenchmarkCancellationToken { get; set; }

    private QuickRedisClient _quick = null!;

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _quick = QuickRedisClient.Standalone(Environment.GetEnvironmentVariable("QUICKREDIS_BENCH_CONNECTION") ?? "127.0.0.1:6379,defaultDatabase=12");
        await _quick.PingAsync();
        await _quick.DelAsync(LockKey);
    }

    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        await _quick.DelAsync(LockKey);
        await _quick.DisposeAsync();
    }

    [Benchmark]
    public async Task AcquireReleaseAsync()
    {
        await using QuickRedisLock? handle = await _quick.AcquireAsync(
            LockKey, TimeSpan.FromSeconds(10), TimeSpan.Zero, cancellationToken: BenchmarkCancellationToken);
    }

    [Benchmark]
    public void AcquireReleaseSync()
    {
        using QuickRedisLock? handle = _quick.Acquire(
            LockKey, TimeSpan.FromSeconds(10), TimeSpan.Zero, cancellationToken: BenchmarkCancellationToken);
    }

    [Benchmark]
    public async Task RefreshAsync100()
    {
        await using QuickRedisLock? handle = await _quick.AcquireAsync(
            LockKey, TimeSpan.FromSeconds(30), TimeSpan.Zero, cancellationToken: BenchmarkCancellationToken);
        for (int i = 0; i < 100; i++)
        {
            await handle!.RefreshAsync(BenchmarkCancellationToken);
        }
    }

    [Benchmark]
    public async Task<QuickRedis.RedisValue> EvalAsyncNoop() =>
        await _quick.EvalAsync("return 1", BenchmarkCancellationToken);

    [Benchmark]
    public async Task<QuickRedis.RedisValue> EvalPreEncodedNoopAsync() =>
        await _quick.EvalPreEncodedAsync(string.Empty, NoopScriptBytes, BenchmarkCancellationToken);

    [Benchmark]
    public async Task AcquireReleaseContended8()
    {
        await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ =>
        {
            await using QuickRedisLock? handle = await _quick.AcquireAsync(
                LockKey, TimeSpan.FromSeconds(10), TimeSpan.FromSeconds(5), cancellationToken: BenchmarkCancellationToken);
            if (handle is null)
            {
                throw new InvalidOperationException("acquire timed out");
            }
        }));
    }
}

[MemoryDiagnoser]
public class HashBenchmarks
{
    private const string Key = "bench:hash:sync";

    [BenchmarkCancellation]
    public CancellationToken BenchmarkCancellationToken { get; set; }

    private QuickRedisClient _quick = null!;

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _quick = QuickRedisClient.Standalone(Environment.GetEnvironmentVariable("QUICKREDIS_BENCH_CONNECTION") ?? "127.0.0.1:6379,defaultDatabase=12");
        var fields = Enumerable.Range(0, 100).ToDictionary(i => $"f{i}", i => (RedisValueInput)i.ToString());
        await _quick.HMSetAsync(Key, fields);
    }

    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        await _quick.DelAsync(Key);
        await _quick.DisposeAsync();
    }

    [Benchmark]
    public async Task<long> HSetAsync() => await _quick.HSetAsync(Key, "f0", "1", BenchmarkCancellationToken);

    [Benchmark]
    public long HSetSync() => _quick.HSet(Key, "f0", "1", BenchmarkCancellationToken);

    [Benchmark]
    public async Task<Dictionary<string, QuickRedis.RedisValue>> HGetAllAsync() =>
        await _quick.HGetAllAsync(Key, BenchmarkCancellationToken);

    [Benchmark]
    public Dictionary<string, QuickRedis.RedisValue> HGetAllSync() =>
        _quick.HGetAll(Key, BenchmarkCancellationToken);
}

[MemoryDiagnoser]
public class DeleteBenchmarks
{
    [Params(1000, 10000)]
    public int Count { get; set; }

    [BenchmarkCancellation]
    public CancellationToken BenchmarkCancellationToken { get; set; }

    private QuickRedisClient _quick = null!;
    private string[] _keys = [];

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _quick = QuickRedisClient.Standalone(Environment.GetEnvironmentVariable("QUICKREDIS_BENCH_CONNECTION") ?? "127.0.0.1:6379,defaultDatabase=12");
    }

    [IterationSetup]
    public async Task SetupKeysAsync()
    {
        _keys = Enumerable.Range(0, Count).Select(i => $"bench:del:{i}").ToArray();
        for (int start = 0; start < _keys.Length; start += 500)
        {
            string[][] commands = _keys[start..Math.Min(start + 500, _keys.Length)]
                .Select(k => new[] { "SET", k, "1" })
                .ToArray();
            await _quick.PipelineAsync(commands, BenchmarkCancellationToken);
        }
    }

    [GlobalCleanup]
    public async Task CleanupAsync() => await _quick.DisposeAsync();

    [Benchmark]
    public Task DelKeysAsync() => _quick.DelAsync(_keys, BenchmarkCancellationToken).AsTask();
}
