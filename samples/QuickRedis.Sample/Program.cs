using QuickRedis;



// 单机：直接传 FreeRedis 兼容连接串
await using var client = QuickRedisClient.Standalone("127.0.0.1:6379,defaultDatabase=12");

if (!await client.PingAsync())
{
    Console.WriteLine("Redis 不可达");
    return;
}

await client.SetAsync("sample:greeting", "hello quickredis", TimeSpan.FromMinutes(1));
Console.WriteLine($"GET = {await client.GetAsync("sample:greeting")}");

await client.HMSetAsync("sample:hash", new Dictionary<string, string>
{
    ["name"] = "quickredis",
    ["aot"] = "true"
});
Console.WriteLine($"HGET = {await client.HGetAsync("sample:hash", "name")}");
foreach ((string field, RedisValue value) in await client.HGetAllAsync("sample:hash"))
{
    Console.WriteLine($"  {field} = {value}");
}

// 管道
RedisResult[] results = await client.PipelineAsync([
    ["GET", "sample:greeting"],
    ["HLEN", "sample:hash"]
]);
Console.WriteLine($"PIPELINE = {results[0].AsValue()} / {results[1].AsValue()}");

// 事务（未 Exec 就 Dispose 会自动 DISCARD，不污染连接池）
await using (QuickRedisTransaction tx = await client.BeginTransactionAsync())
{
    tx.QueueSet("sample:tx", "1").QueueIncr("sample:counter");
    RedisValue[]? txResults = await tx.ExecAsync();
    Console.WriteLine($"TX = {string.Join(", ", txResults?.Select(v => v.ToString()) ?? ["<watch aborted>"])}");
}

// SCAN 增量遍历（生产环境代替 KEYS）
long cursor = 0;
do
{
    (cursor, RedisValue[] keys) = await client.ScanAsync(cursor, match: "sample:*", count: 10);
    Console.WriteLine($"SCAN batch = {keys.Length}");
}
while (cursor != 0);

// 其它拓扑（按实际环境选择其一）：
// var sentinel = QuickRedisClient.Sentinel("mymaster", "s1:26379", "s2:26379");
// var cluster = QuickRedisClient.Cluster("n1:6379", "n2:6379", "n3:6379");
// var masterReplica = QuickRedisClient.MasterReplica("master:6379", "replica1:6379", "replica2:6379");

await client.DelAsync("sample:greeting", "sample:hash", "sample:tx", "sample:counter");
