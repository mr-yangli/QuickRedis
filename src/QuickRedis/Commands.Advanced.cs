using System.Globalization;
using System.Net.Sockets;
using System.Text;
using QuickRedis.Internal;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- Script -------------------------------------------------------------------------

    /// <summary>EVAL：执行 Lua 脚本</summary>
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
        RedisResult result = await ExecuteResultAsync([.. cmd], key, true,false, cancellationToken);
        return result.AsValue();
    }

    /// <summary>EVAL：执行 Lua 脚本</summary>
    public ValueTask<RedisValue> EvalAsync(string script, CancellationToken cancellationToken = default) =>
        EvalAsync(script, [], [], cancellationToken);

    /// <summary>
    /// 执行预编码的 Lua 脚本（重复执行同一脚本的热路径：脚本字节只编码一次，参数为联合类型）。
    /// 单 key 路由（集群按 key 定槽）；无 key 传 <see cref="string.Empty"/>。
    /// 返回 <see cref="RedisResult"/>：脚本返回表时用 <see cref="RedisResult.AsArray"/>，标量用 <see cref="RedisResult.AsValue"/>。
    /// </summary>
    public ValueTask<RedisResult> EvalAsync(
        byte[] script,
        string key,
        IReadOnlyList<RedisValueInput>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        EvalPreEncodedResultAsync(
            key,
            script,
            cancellationToken,
            arguments as RedisValueInput[] ?? arguments?.ToArray() ?? []
        );

    /// <summary>同步版预编码 EVAL（独占连接同步 I/O）；返回 <see cref="RedisResult"/>，标量/表均保真。</summary>
    public RedisResult Eval(
        byte[] script,
        string key,
        IReadOnlyList<RedisValueInput>? arguments = null,
        CancellationToken cancellationToken = default
    ) =>
        EvalPreEncodedResultSync(
            key,
            script,
            cancellationToken,
            arguments as RedisValueInput[] ?? arguments?.ToArray() ?? []
        );

    /// <summary>EVALSHA：按脚本摘要执行</summary>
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

    /// <summary>SCRIPT LOAD：把脚本载入服务器缓存，返回 sha1</summary>
    public async ValueTask<RedisValue> ScriptLoadAsync(string script, CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["SCRIPT", "LOAD", script], string.Empty, true, cancellationToken);

    /// <summary>SCRIPT EXISTS：查询脚本是否已在缓存</summary>
    public async ValueTask<bool[]> ScriptExistsAsync(params string[] sha1s)
    {
        RedisResult result = await ExecuteResultAsync(["SCRIPT", "EXISTS", .. sha1s], string.Empty);
        return result.IsArray ? result.AsArray().Select(x => x.AsValue().ToBoolean()).ToArray() : [];
    }

    /// <summary>FLUSHDB：清空当前库</summary>
    public async ValueTask FlushDbAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["FLUSHDB"], string.Empty, true, cancellationToken);

    // ---- Server -------------------------------------------------------------------------

    /// <summary>PING：连通性探测</summary>
    public async ValueTask<bool> PingAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["PING"], string.Empty, cancellationToken: cancellationToken)).ToString().Equals("PONG", StringComparison.OrdinalIgnoreCase);

    /// <summary>INFO：服务器信息（分节返回，节点本地）</summary>
    public async ValueTask<RedisValue> InfoAsync(string section = "server", CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["INFO", section], string.Empty, cancellationToken: cancellationToken);

    /// <summary>DBSIZE：当前库键数（节点本地）</summary>
    public async ValueTask<long> DbSizeAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["DBSIZE"], string.Empty, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>CLUSTER INFO：集群状态（节点本地）</summary>
    public async ValueTask<RedisValue> ClusterInfoAsync(CancellationToken cancellationToken = default) =>
        await ExecuteAsync(["CLUSTER", "INFO"], string.Empty, cancellationToken: cancellationToken);

    /// <summary>CLUSTER NODES：节点表</summary>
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

    /// <summary>CONFIG GET：读服务器配置项</summary>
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

    /// <summary>CONFIG SET：改服务器配置项</summary>
    public async ValueTask<bool> ConfigSetAsync(string parameter, string value, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["CONFIG", "SET", parameter, value], string.Empty, true, cancellationToken)).ToBoolean();

    /// <summary>CLIENT SETNAME：给本连接命名</summary>
    /// <summary>
    /// CLIENT SETNAME：设置**池级**连接名。它做两件事——给当前正在用的共享连接命名，
    /// 并让此后**每条新建连接**在握手阶段自动带上该名字（覆盖哨兵/集群/主从下的全部连接池）。
    /// 只命名某一条连接在池化客户端里没有意义（CLIENT LIST 只会看到一条带名字）；
    /// 希望从第一条连接起就带名字，直接在连接串里写 <c>name=...</c>。
    /// </summary>
    public async ValueTask<bool> ClientSetNameAsync(string name, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        if (name.Length > 128 || name.Any(char.IsWhiteSpace) || name.Any(char.IsControl))
        {
            throw new ArgumentException("客户端名不能含空白或控制字符且长度需 ≤128（服务端会拒绝这类名字）", nameof(name));
        }

        // 先让服务端确认接受，再落地池级覆盖：反过来（先覆盖再发命令）一旦服务端拒绝，
        // 这条坏名字就永久留在 EffectiveEndPoint 上，此后每条新建连接都会在握手阶段失败。
        bool applied = (await ExecuteAsync(["CLIENT", "SETNAME", name], string.Empty, true, cancellationToken)).ToBoolean();
        if (applied)
        {
            _router.SetClientName(name);
        }

        return applied;
    }

    /// <summary>CLIENT GETNAME：读一条独占连接的名字（即池级命名是否已对新建连接生效）。</summary>
    public async ValueTask<RedisValue> ClientGetNameAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["CLIENT", "GETNAME"], string.Empty, false, true, cancellationToken)).AsValue();

    /// <summary>SCRIPT FLUSH：清空脚本缓存</summary>
    public async ValueTask<bool> ScriptFlushAsync(CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SCRIPT", "FLUSH"], string.Empty, true, cancellationToken)).ToBoolean();

    // ---- Bitmap / HyperLogLog / Geo / Stream ----------------------------------------------

    /// <summary>SETBIT：置指定位，返回旧值</summary>
    public async ValueTask<bool> SetBitAsync(string key, long offset, bool value, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["SETBIT", key, offset.ToString(CultureInfo.InvariantCulture), value ? "1" : "0"], key, true, cancellationToken)).ToBoolean();

    /// <summary>GETBIT：读取指定位</summary>
    public async ValueTask<bool> GetBitAsync(string key, long offset, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["GETBIT", key, offset.ToString(CultureInfo.InvariantCulture)], key, cancellationToken: cancellationToken)).ToBoolean();

    /// <summary>BITCOUNT：统计置位的数量，可带区间与位/字节单位</summary>
    public async ValueTask<long> BitCountAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["BITCOUNT", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>BITCOUNT：统计置位的数量，可带区间与位/字节单位</summary>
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

    /// <summary>PFADD：向 HyperLogLog 添加元素</summary>
    public async ValueTask<long> PfAddAsync(string key, params string[] elements) =>
        (await ExecuteAsync(["PFADD", key, .. elements], key, true)).ToInt64();

    /// <summary>PFCOUNT：估算基数</summary>
    public async ValueTask<long> PfCountAsync(params string[] keys)
    {
        if (keys.Length == 0)
        {
            throw new ArgumentException("至少需要一个 key", nameof(keys));
        }

        return (await ExecuteAsync(["PFCOUNT", .. keys], keys[0])).ToInt64();
    }

    /// <summary>PFMERGE：合并多个 HyperLogLog</summary>
    public async ValueTask<bool> PfMergeAsync(string destination, params string[] sources) =>
        (await ExecuteAsync(["PFMERGE", destination, .. sources], destination, true)).ToBoolean();

    /// <summary>GEOADD：添加地理坐标，可带 NX/XX/CH</summary>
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

    /// <summary>GEODIST：两点间距离</summary>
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

    /// <summary>GEOHASH：取成员的 geohash 字符串</summary>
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

    /// <summary>XADD：追加流条目，返回条目 ID</summary>
    public ValueTask<RedisValue> XAddAsync(string key, string field, string value, CancellationToken cancellationToken = default) =>
        XAddAsync(key, [new KeyValuePair<string, RedisValueInput>(field, value)], null, cancellationToken);

    /// <summary>XLEN：流长度</summary>
    public async ValueTask<long> XLenAsync(string key, CancellationToken cancellationToken = default) =>
        (await ExecuteAsync(["XLEN", key], key, cancellationToken: cancellationToken)).ToInt64();

    /// <summary>
    /// 按 ID 区间读流：每项为 [id, [field, value, ...]]。start/end 默认 "-" / "+"。
    /// </summary>
    public ValueTask<RedisResult[]> XRangeAsync(string key, string start = "-", string end = "+", long? count = null, CancellationToken cancellationToken = default) =>
        XRangeCoreAsync("XRANGE", key, start, end, count, cancellationToken);

    /// <summary>XREVRANGE：按 ID 区间反向读取条目</summary>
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

        // XREADGROUP 在服务器侧记为 write（它会推进组的 PEL），标成读会被路由到副本并报 READONLY。
        RedisResult result = await ExecuteResultAsync(
            [.. args],
            streamArray[0].Key,
            command == "XREADGROUP",
            blockMs.HasValue,
            cancellationToken
        );
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>XDEL：删除条目，返回删除数</summary>
    public async ValueTask<long> XDelAsync(string key, params string[] ids) =>
        (await ExecuteAsync(["XDEL", key, .. ids], key, true)).ToInt64();

    /// <summary>XTRIM：按 MAXLEN/MINID 裁剪流</summary>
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

    /// <summary>XGROUP CREATE：创建消费者组</summary>
    public async ValueTask<bool> XGroupCreateAsync(string key, string group, string id = "$", bool mkStream = false, CancellationToken cancellationToken = default)
    {
        List<string> args = ["XGROUP", "CREATE", key, group, id];
        if (mkStream)
        {
            args.Add("MKSTREAM");
        }

        return (await ExecuteAsync([.. args], key, true, cancellationToken)).ToBoolean();
    }

    /// <summary>XACK：确认条目，返回确认数</summary>
    public async ValueTask<long> XAckAsync(string key, string group, params string[] ids) =>
        (await ExecuteAsync(["XACK", key, group, .. ids], key, true)).ToInt64();

    // ---- Pipeline ------------------------------------------------------------------------

    /// <summary>
    /// 管道：一次性发送多条命令并按顺序读取回复（同一路由节点）。
    /// 走独占连接"一次写出、顺序直读 N 条"（与事务/阻塞命令同通道）：无逐命令 PendingCommand/
    /// 取消注册/读循环续体乒乓开销。并发管道各自租独占连接，上限受 MaxPoolSize 约束。
    /// </summary>
    public async ValueTask<RedisResult[]> PipelineAsync(
        IReadOnlyList<string[]> commands,
        CancellationToken cancellationToken = default
    )
    {
        ThrowIfDisposed();
        if (commands.Count == 0)
        {
            return [];
        }

        string routeKey = commands[0].Length > 1 ? commands[0][1] : string.Empty;
        Span<byte> routeBytes = stackalloc byte[Encoding.UTF8.GetMaxByteCount(routeKey.Length)];
        int routeWritten = Encoding.UTF8.GetBytes(routeKey, routeBytes);
        int slot = RedisSlot.GetSlot(routeBytes[..routeWritten]);
        // 管道常含写命令：按写路由（主节点/主从主库），避免 SET 管道被路由到只读副本。
        byte[] batch = RespWriter.EncodeBatch(commands);
        for (int attempt = 0; attempt < 4; attempt++)
        {
            RedisConnectionPool? pool = null;
            RedisConnection? connection = null;
            try
            {
                // 解析与租用也放进 try：故障切换期间旧池可能已被释放（ODE），
                // 新建连接也可能抛 SocketException/EndOfStreamException，这些都应走重试而不是直接冒泡。
                pool = await _router.ResolveAsync(true, slot, cancellationToken);
                connection = await pool.RentAsync(cancellationToken);
                return await connection.SendPipelineResultsAsync(batch, commands.Count, cancellationToken);
            }
            catch (RedisServerException ex) when (
                attempt == 0
                && TryParseRedirect(ex.RedisMessage, out char kind, out int redirectedSlot, out string endpoint)
                && kind == 'M'
            )
            {
                // 槽位缓存过期：刷新拓扑后整批重试。MOVED 表示该槽的命令未被目标节点执行，
                // 同一槽管道的重发不会产生副作用；跨槽管道本身违反“同一路由节点”的约定。
                await _router.HandleRedirectAsync(new RedisRedirectException(kind, redirectedSlot, endpoint), cancellationToken);
                slot = redirectedSlot;
                continue;
            }
            catch (RedisServerException)
            {
                // 错误回复已完整读取，连接健康：直接抛给调用方（与多路复用语义一致）。
                throw;
            }
            catch (Exception ex) when (connection is null && ex is EndOfStreamException or ObjectDisposedException or TimeoutException)
            {
                // 尚未租到连接，命令一个字节都没写出：重试安全，不受写重发开关限制。
                continue;
            }
            catch (Exception ex) when (ex is EndOfStreamException or ObjectDisposedException)
            {
                if (connection is not null)
                {
                    await connection.DisposeAsync();
                }

                // 整批管道按写处理：批内可能含 INCR/LPUSH，重发即可能二次生效。
                if (!MayResendOnDisconnect(true))
                {
                    throw WriteRetrySuppressed(ex);
                }

                continue;
            }
            catch (SocketException) when (connection is null)
            {
                // 连接建立阶段失败，尚未写出任何字节：换节点/重连重试是安全的。
                continue;
            }
            catch
            {
                // 取消/解析异常可能留下半条未读回复：必须丢弃连接，不能带回连接池。
                if (connection is not null)
                {
                    await connection.DisposeAsync();
                }

                throw;
            }
            finally
            {
                if (connection is not null)
                {
                    await pool!.ReturnAsync(connection);
                }
            }
        }

        throw new RedisException("Redis 请求重试次数已用尽");
    }
}
