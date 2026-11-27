using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Diagnosers;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Toolchains.InProcess.Emit;
using QuickRedis;
using SharpRedis;

// FreeRedis 包内程序集未标记 optimized；BDN 生成的子进程也会继承多目标 props。
// 沿用 QuickJob 基准的家规：禁用优化校验 + InProcess 工具链。
var config = ManualConfig.CreateMinimumViable()
    .AddDiagnoser(MemoryDiagnoser.Default)
    .AddJob(Job.Default
        .WithIterationCount(10)
        .WithWarmupCount(5)
        .WithToolchain(InProcessEmitToolchain.From(InProcessEmitSettings.Default)))
    .WithOptions(ConfigOptions.DisableOptimizationsValidator);

BenchmarkRunner.Run<ClientBenchmarks>(config, args: args);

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
    private Redis? _sharp;

    [GlobalSetup]
    public async Task SetupAsync()
    {
        string cs = Environment.GetEnvironmentVariable("QUICKREDIS_BENCH_CONNECTION")
                    ?? "127.0.0.1:6379,defaultDatabase=12";
        _quick = QuickRedisClient.Standalone(cs);
        _free = new FreeRedis.RedisClient(cs);
        _sharp = Redis.UseStandalone(
            Environment.GetEnvironmentVariable("SHARPREDIS_BENCH_CONNECTION")
            ?? "host=127.0.0.1,port=6379,database=12");
        await _quick.PingAsync();
    }

    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        if (_quick is not null)
        {
            await _quick.DisposeAsync();
        }

        _free?.Dispose();
        _sharp?.Dispose();
    }

    [Benchmark(Baseline = true)]
    public async Task<long> FreeRedis_GetAsync() => long.TryParse(await _free!.GetAsync("bench:key"), out long v) ? v : 0;

    [Benchmark]
    public async Task<long> QuickRedis_GetAsync() => (await _quick!.GetAsync("bench:key")).ToInt64();

    [Benchmark]
    public async Task SharpRedis_GetAsync() => await _sharp!.String.GetAsync("bench:key");

    [Benchmark]
    public async Task FreeRedis_SetAsync() => await _free!.SetAsync("bench:key", "123");

    [Benchmark]
    public async Task QuickRedis_SetAsync() => await _quick!.SetAsync("bench:key", "123");

    [Benchmark]
    public async Task SharpRedis_SetAsync() => await _sharp!.String.SetAsync("bench:key", "123");

    private const int Concurrency = 32;

    [Benchmark]
    public async Task QuickRedis_ConcurrentGet32()
    {
        await Task.WhenAll(Enumerable.Range(0, Concurrency).Select(async _ => await _quick!.GetAsync("bench:key")));
    }

    [Benchmark]
    public async Task FreeRedis_ConcurrentGet32()
    {
        await Task.WhenAll(Enumerable.Range(0, Concurrency).Select(_ => _free!.GetAsync("bench:key")));
    }

    [Benchmark]
    public async Task SharpRedis_ConcurrentGet32()
    {
        await Task.WhenAll(Enumerable.Range(0, Concurrency).Select(async _ => await _sharp!.String.GetAsync("bench:key")));
    }

    private static readonly string[][] PipelineCommands =
        Enumerable.Range(0, 100).Select(_ => new[] { "GET", "bench:key" }).ToArray();

    [Benchmark]
    public async Task QuickRedis_Pipeline100() => await _quick!.PipelineAsync(PipelineCommands);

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
}
