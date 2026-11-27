using System.Globalization;
using System.Text;
using QuickRedis.Internal;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- Script -------------------------------------------------------------------------

    public async ValueTask<RedisValue> EvalAsync(
        string script,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    )
    {
        var cmd = new List<string> { "EVAL", script, keys.Count.ToString(CultureInfo.InvariantCulture) };
        cmd.AddRange(keys);
        cmd.AddRange(arguments);
        string key = keys.Count > 0 ? keys[0] : string.Empty;
        return await ExecuteAsync([.. cmd], key, true, cancellationToken);
    }

    public ValueTask<RedisValue> EvalAsync(string script, CancellationToken cancellationToken = default) =>
        EvalAsync(script, [], [], cancellationToken);

    public async ValueTask<RedisValue> EvalShaAsync(
        string sha1,
        IReadOnlyList<string> keys,
        IReadOnlyList<string> arguments,
        CancellationToken cancellationToken = default
    )
    {
        var cmd = new List<string> { "EVALSHA", sha1, keys.Count.ToString(CultureInfo.InvariantCulture) };
        cmd.AddRange(keys);
        cmd.AddRange(arguments);
        return await ExecuteAsync([.. cmd], keys.Count > 0 ? keys[0] : string.Empty, true, cancellationToken);
    }

    public async ValueTask<RedisValue> ScriptLoadAsync(string script, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["SCRIPT", "LOAD", script], string.Empty, true, cancellationToken);

    public async ValueTask<bool[]> ScriptExistsAsync(params string[] sha1s)
    {
        RedisResult result = await ExecuteResultAsync(["SCRIPT", "EXISTS", .. sha1s], string.Empty);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue().ToBoolean()).ToArray() : [];
    }

    public async ValueTask FlushDbAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["FLUSHDB"], string.Empty, true, cancellationToken);

    // ---- Server -------------------------------------------------------------------------

    public async ValueTask<bool> PingAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["PING"], string.Empty, cancellationToken: cancellationToken)).ToString().Equals("PONG", StringComparison.OrdinalIgnoreCase);

    public async ValueTask<RedisValue> InfoAsync(string section = "server", CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["INFO", section], string.Empty, cancellationToken: cancellationToken);

    public async ValueTask<long> DbSizeAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["DBSIZE"], string.Empty, cancellationToken: cancellationToken)).ToInt64();

    public async ValueTask<RedisValue> ClusterInfoAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["CLUSTER", "INFO"], string.Empty, cancellationToken: cancellationToken);

    public async ValueTask<RedisValue> ClusterNodesAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["CLUSTER", "NODES"], string.Empty, cancellationToken: cancellationToken);

    /// <summary>
    /// 服务器时间（Unix 秒 + 微秒）。
    /// </summary>
    public async ValueTask<(long Seconds, long Microseconds)> TimeAsync(CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["TIME"], string.Empty, cancellationToken: cancellationToken);
        RedisResult[] parts = result.IsArray ? result.AsArray() : [];
        return parts.Length >= 2 ? (parts[0].AsValue().ToInt64(), parts[1].AsValue().ToInt64()) : (0, 0);
    }

    public async ValueTask<Dictionary<string, string>> ConfigGetAsync(string parameter, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["CONFIG", "GET", parameter], string.Empty, cancellationToken: cancellationToken);
        RedisResult[] fields = result.IsArray ? result.AsArray() : [];
        var dict = new Dictionary<string, string>(fields.Length / 2, StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i + 1 < fields.Length; i += 2)
        {
            dict[fields[i].AsValue().ToString()] = fields[i + 1].AsValue().ToString();
        }

        return dict;
    }

    public async ValueTask<bool> ConfigSetAsync(string parameter, string value, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["CONFIG", "SET", parameter, value], string.Empty, true, cancellationToken)).ToBoolean();

    public async ValueTask<bool> ClientSetNameAsync(string name, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["CLIENT", "SETNAME", name], string.Empty, true, cancellationToken)).ToBoolean();

    public async ValueTask<RedisValue> ClientGetNameAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["CLIENT", "GETNAME"], string.Empty, cancellationToken: cancellationToken);

    public async ValueTask<bool> ScriptFlushAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SCRIPT", "FLUSH"], string.Empty, true, cancellationToken)).ToBoolean();

    // ---- Bitmap / HyperLogLog / Geo / Stream ----------------------------------------------

    public async ValueTask<bool> SetBitAsync(string key, long offset, bool value, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SETBIT", key, offset.ToString(CultureInfo.InvariantCulture), value ? "1" : "0"], key, true, cancellationToken)).ToBoolean();

    public async ValueTask<bool> GetBitAsync(string key, long offset, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["GETBIT", key, offset.ToString(CultureInfo.InvariantCulture)], key, cancellationToken: cancellationToken)).ToBoolean();

    public async ValueTask<long> BitCountAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["BITCOUNT", key], key, cancellationToken: cancellationToken)).ToInt64();

    public async ValueTask<long> BitCountAsync(string key, long start, long end, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(
            ["BITCOUNT", key, start.ToString(CultureInfo.InvariantCulture), end.ToString(CultureInfo.InvariantCulture)],
            key,
            cancellationToken: cancellationToken
        )).ToInt64();

    /// <summary>
    /// 第一个置位/清零位的位置；空串查 1 返回 -1。
    /// </summary>
    public async ValueTask<long> BitPosAsync(string key, bool bit, long? start = null, long? end = null, CancellationToken cancellationToken = default)
    {
        if (start.HasValue != end.HasValue)
        {
            throw new ArgumentException("start 与 end 需同时提供");
        }

        List<string> args = ["BITPOS", key, bit ? "1" : "0"];
        if (start.HasValue)
        {
            args.Add(start.Value.ToString(CultureInfo.InvariantCulture));
            args.Add(end!.Value.ToString(CultureInfo.InvariantCulture));
        }

        return (await ExecuteAsync([.. args], key, cancellationToken: cancellationToken)).ToInt64();
    }

    /// <summary>
    /// 位运算（AND/OR/XOR/NOT）写入 destination，返回目标长度（字节）。
    /// </summary>
    public async ValueTask<long> BitOpAsync(string operation, string destination, params string[] keys) =>
        (await ExecuteAsync(["BITOP", operation, destination, .. keys], destination, true)).ToInt64();

    public async ValueTask<long> PfAddAsync(string key, params string[] elements) =>
        (await ExecuteAsync(["PFADD", key, .. elements], key, true)).ToInt64();

    public async ValueTask<long> PfCountAsync(params string[] keys) =>
        (await ExecuteAsync(["PFCOUNT", .. keys], keys[0])).ToInt64();

    public async ValueTask<bool> PfMergeAsync(string destination, params string[] sources) =>
        (await ExecuteAsync(["PFMERGE", destination, .. sources], destination, true)).ToBoolean();

    public async ValueTask<long> GeoAddAsync(string key, IEnumerable<(double Longitude, double Latitude, string Member)> positions, CancellationToken cancellationToken = default)
    {
        var args = new List<string> { "GEOADD", key };
        foreach ((double lon, double lat, string member) in positions)
        {
            args.Add(lon.ToString("R", CultureInfo.InvariantCulture));
            args.Add(lat.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member);
        }

        return args.Count == 2 ? 0 : (await ExecuteAsync([.. args], key, true, cancellationToken)).ToInt64();
    }

    public async ValueTask<RedisValue> GeoDistanceAsync(string key, string member1, string member2, string unit = "km", CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["GEODIST", key, member1, member2, unit], key, cancellationToken: cancellationToken);

    /// <summary>
    /// 成员坐标；不存在的成员对应位置为 null。
    /// </summary>
    public async ValueTask<(double Longitude, double Latitude)?[]> GeoPosAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["GEOPOS", key, .. members], key, cancellationToken: cancellationToken);
        if (!result.IsArray)
        {
            return [];
        }

        return result.AsArray().Select(item =>
        {
            RedisResult[] pair = item.IsArray ? item.AsArray() : [];
            if (pair.Length < 2)
            {
                return ((double, double)?)null;
            }

            double lon = double.Parse(pair[0].AsValue().ToString(), CultureInfo.InvariantCulture);
            double lat = double.Parse(pair[1].AsValue().ToString(), CultureInfo.InvariantCulture);
            return (lon, lat);
        }).ToArray();
    }

    public async ValueTask<RedisValue[]> GeoHashAsync(string key, IEnumerable<string> members, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["GEOHASH", key, .. members], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray().Select(item => item.AsValue()).ToArray() : [];
    }

    /// <summary>
    /// 追加流条目，返回条目 ID（如 "1638126030001-0"）。id 传 null 用 "*" 自动生成。
    /// </summary>
    public async ValueTask<RedisValue> XAddAsync(
        string key,
        IEnumerable<KeyValuePair<string, RedisValueInput>> entries,
        string? id = null,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<RedisValueInput> { "XADD", key, id ?? "*" };
        foreach (KeyValuePair<string, RedisValueInput> entry in entries)
        {
            args.Add(entry.Key);
            args.Add(entry.Value);
        }

        if (args.Count == 3)
        {
            throw new ArgumentException("XADD 至少需要一个 field/value 对", nameof(entries));
        }

        return (await ExecuteInputsAsync(key, true, cancellationToken, [.. args])).AsValue();
    }

    public ValueTask<RedisValue> XAddAsync(string key, string field, string value, CancellationToken cancellationToken = default) =>
        XAddAsync(key, [new KeyValuePair<string, RedisValueInput>(field, value)], null, cancellationToken);

    public async ValueTask<long> XLenAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["XLEN", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>
    /// 按 ID 区间读流：每项为 [id, [field, value, ...]]。start/end 默认 "-" / "+"。
    /// </summary>
    public ValueTask<RedisResult[]> XRangeAsync(string key, string start = "-", string end = "+", long? count = null, CancellationToken cancellationToken = default) =>
        XRangeCoreAsync("XRANGE", key, start, end, count, cancellationToken);

    public ValueTask<RedisResult[]> XRevRangeAsync(string key, string end = "+", string start = "-", long? count = null, CancellationToken cancellationToken = default) =>
        XRangeCoreAsync("XREVRANGE", key, end, start, count, cancellationToken);

    private async ValueTask<RedisResult[]> XRangeCoreAsync(string command, string key, string start, string end, long? count, CancellationToken cancellationToken)
    {
        List<string> args = [command, key, start, end];
        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        RedisResult result = await ExecuteResultAsync([.. args], key, cancellationToken: cancellationToken);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>
    /// 跨流读取（XREAD）：每项为 [key, entries]。blockMs 非 null 时阻塞等待，独占一条池化连接。
    /// </summary>
    public ValueTask<RedisResult[]> XReadAsync(IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, CancellationToken cancellationToken = default) =>
        XReadCoreAsync("XREAD", null, null, streams, count, blockMs, false, cancellationToken);

    /// <summary>
    /// 消费组读取（XREADGROUP）：streams 的 value 用 "&gt;" 表示从未投递的新消息。
    /// </summary>
    public ValueTask<RedisResult[]> XReadGroupAsync(string group, string consumer, IEnumerable<KeyValuePair<string, string>> streams, long? count = null, long? blockMs = null, bool noAck = false, CancellationToken cancellationToken = default) =>
        XReadCoreAsync("XREADGROUP", group, consumer, streams, count, blockMs, noAck, cancellationToken);

    private async ValueTask<RedisResult[]> XReadCoreAsync(string command, string? group, string? consumer, IEnumerable<KeyValuePair<string, string>> streams, long? count, long? blockMs, bool noAck, CancellationToken cancellationToken)
    {
        KeyValuePair<string, string>[] streamArray = streams.ToArray();
        if (streamArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个流", nameof(streams));
        }

        List<string> args = [command];
        if (group is not null)
        {
            args.Add("GROUP");
            args.Add(group);
            args.Add(consumer ?? throw new ArgumentNullException(nameof(consumer)));
        }

        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (blockMs.HasValue)
        {
            args.Add("BLOCK");
            args.Add(blockMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (noAck)
        {
            args.Add("NOACK");
        }

        args.Add("STREAMS");
        foreach (KeyValuePair<string, string> stream in streamArray)
        {
            args.Add(stream.Key);
        }

        foreach (KeyValuePair<string, string> stream in streamArray)
        {
            args.Add(stream.Value);
        }

        RedisResult result = await ExecuteResultAsync(
            [.. args],
            streamArray[0].Key,
            cancellationToken: cancellationToken,
            blocking: blockMs.HasValue
        );
        return result.IsArray ? result.AsArray() : [];
    }

    public async ValueTask<long> XDelAsync(string key, params string[] ids) =>
        (await ExecuteAsync(["XDEL", key, .. ids], key, true)).ToInt64();

    public async ValueTask<long> XTrimAsync(string key, long maxLen, bool approximate = true, CancellationToken cancellationToken = default)
    {
        // 精确模式不带修饰符（MAXLEN n 默认精确；"=" 需要 Redis 6.2+）。
        List<string> args = ["XTRIM", key, "MAXLEN"];
        if (approximate)
        {
            args.Add("~");
        }

        args.Add(maxLen.ToString(CultureInfo.InvariantCulture));
        return (await ExecuteAsync([.. args], key, true, cancellationToken)).ToInt64();
    }

    public async ValueTask<bool> XGroupCreateAsync(string key, string group, string id = "$", bool mkStream = false, CancellationToken cancellationToken = default)
    {
        List<string> args = ["XGROUP", "CREATE", key, group, id];
        if (mkStream)
        {
            args.Add("MKSTREAM");
        }

        return (await ExecuteAsync([.. args], key, true, cancellationToken)).ToBoolean();
    }

    public async ValueTask<long> XAckAsync(string key, string group, params string[] ids) =>
        (await ExecuteAsync(["XACK", key, group, .. ids], key, true)).ToInt64();

    // ---- Pipeline ------------------------------------------------------------------------

    /// <summary>
    /// 管道：一次性发送多条命令并按顺序读取回复（同一路由节点）。
    /// </summary>
    public async ValueTask<RedisResult[]> PipelineAsync(
        IReadOnlyList<string[]> commands,
        CancellationToken cancellationToken = default
    )
    {
        if (commands.Count == 0)
        {
            return [];
        }

        string routeKey = commands[0].Length > 1 ? commands[0][1] : string.Empty;
        Span<byte> routeBytes = stackalloc byte[Encoding.UTF8.GetMaxByteCount(routeKey.Length)];
        int routeWritten = Encoding.UTF8.GetBytes(routeKey, routeBytes);
        int slot = RedisSlot.GetSlot(routeBytes[..routeWritten]);
        RedisConnectionPool pool = await _router.ResolveAsync(false, slot, cancellationToken);
        RedisResult[] results = await pool.SendBatchAsync(
            RespWriter.EncodeBatch(commands),
            commands.Count,
            cancellationToken
        );

        foreach (RedisResult result in results)
        {
            if (result.IsError)
            {
                throw new RedisServerException(result.ErrorMessage!);
            }
        }

        return results;
    }
}
