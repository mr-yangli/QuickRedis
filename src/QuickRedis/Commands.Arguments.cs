using System.Globalization;
using QuickRedis.Internal;

namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- 变长参数的数组形态 -----------------------------------------------------------------
    // 异步面的多路复用路径要把参数数组留在堆上（重定向/故障切换重试时靠它重新编码）。
    // 变长命令在这里先拼进池化缓冲、再一次性拷成精确大小的数组；调用点自己不能用 RentedArgs
    // 包住 await（ref struct 不能跨 await），也不能先建 List 再展开（List 对象、扩容、展开三次分配）。

    /// <summary>EVAL / EVALSHA / FCALL：动词 + 脚本或函数名 + key 个数 + keys + arguments。</summary>
    private static string[] ScriptArguments(string verb, string script, IReadOnlyList<string> keys, IReadOnlyList<string> arguments)
    {
        string[] cmd = new string[3 + keys.Count + arguments.Count];
        cmd[0] = verb;
        cmd[1] = script;
        cmd[2] = keys.Count.ToString(CultureInfo.InvariantCulture);
        for (int i = 0; i < keys.Count; i++)
        {
            cmd[3 + i] = keys[i];
        }

        for (int i = 0; i < arguments.Count; i++)
        {
            cmd[3 + keys.Count + i] = arguments[i];
        }

        return cmd;
    }

    /// <summary>头部 + 数组 + 尾部拼成一个精确大小的数组。</summary>
    private static string[] Concat(string[] middle, scoped ReadOnlySpan<string> tail, params scoped ReadOnlySpan<string> head)
    {
        string[] args = new string[head.Length + middle.Length + tail.Length];
        head.CopyTo(args);
        middle.CopyTo(args, head.Length);
        tail.CopyTo(args.AsSpan(head.Length + middle.Length));
        return args;
    }

    /// <summary>ZADD key [修饰符] score member …；header 是成员段的起点，没有成员时与数组长度相等。</summary>
    private static string[] ZAddArguments(
        string key,
        IEnumerable<KeyValuePair<double, string>> members,
        ZAddFlags flags,
        out int header
    )
    {
        using var args = RentedArgs<string>.Rent(16);
        args.Add("ZADD");
        args.Add(key);
        args.Advance(AppendZAddFlags(args.Free, flags));
        header = args.Count;
        foreach (KeyValuePair<double, string> member in members)
        {
            args.Add(member.Key.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member.Value);
        }

        return args.ToArray();
    }

    /// <summary>GEOADD key [NX] [XX] [CH] lon lat member …；header 是坐标段的起点。</summary>
    private static string[] GeoAddArguments(
        string key,
        IEnumerable<(double Longitude, double Latitude, string Member)> positions,
        bool nx,
        bool xx,
        bool ch,
        out int header
    )
    {
        using var args = RentedArgs<string>.Rent(16);
        args.Add("GEOADD");
        args.Add(key);
        if (nx)
        {
            args.Add("NX");
        }

        if (xx)
        {
            args.Add("XX");
        }

        if (ch)
        {
            args.Add("CH");
        }

        header = args.Count;
        foreach ((double longitude, double latitude, string member) in positions)
        {
            args.Add(longitude.ToString("R", CultureInfo.InvariantCulture));
            args.Add(latitude.ToString("R", CultureInfo.InvariantCulture));
            args.Add(member);
        }

        return args.ToArray();
    }

    /// <summary>MSET / MSETNX key value …；没有任何键值对时 firstKey 为空串。</summary>
    private static RedisValueInput[] MSetArguments(
        string command,
        IEnumerable<KeyValuePair<string, RedisValueInput>> items,
        out string firstKey
    )
    {
        firstKey = string.Empty;
        using var args = RentedArgs<RedisValueInput>.Rent(16);
        args.Add(command);
        foreach (KeyValuePair<string, RedisValueInput> item in items)
        {
            if (args.Count == 1)
            {
                firstKey = item.Key;
            }

            args.Add(item.Key);
            args.Add(item.Value);
        }

        return args.ToArray();
    }

    /// <summary>XADD key [NOMKSTREAM] [裁剪] id field value …；header 是 field/value 段的起点。</summary>
    private static RedisValueInput[] XAddArguments(
        string key,
        IEnumerable<KeyValuePair<string, RedisValueInput>> entries,
        string id,
        StreamTrimOptions? trim,
        bool noMkStream,
        out int header
    )
    {
        using var args = RentedArgs<RedisValueInput>.Rent(16);
        args.Add("XADD");
        args.Add(key);
        if (noMkStream)
        {
            args.Add("NOMKSTREAM");
        }

        args.Advance(AppendTrimArgs(args.Free, trim));
        args.Add(id);
        header = args.Count;
        foreach (KeyValuePair<string, RedisValueInput> entry in entries)
        {
            args.Add(entry.Key);
            args.Add(entry.Value);
        }

        return args.ToArray();
    }

    /// <summary>XREAD / XREADGROUP [GROUP group consumer] [COUNT n] [BLOCK ms] [NOACK] STREAMS key… id…</summary>
    private static string[] XReadArguments(
        string command,
        string? group,
        string? consumer,
        KeyValuePair<string, string>[] streams,
        long? count,
        long? blockMs,
        bool noAck
    )
    {
        using var args = RentedArgs<string>.Rent(12 + 2 * streams.Length);
        args.Add(command);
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
        foreach (KeyValuePair<string, string> stream in streams)
        {
            args.Add(stream.Key);
        }

        foreach (KeyValuePair<string, string> stream in streams)
        {
            args.Add(stream.Value);
        }

        return args.ToArray();
    }

    /// <summary>LMPOP / ZMPOP / BLMPOP / BZMPOP：[超时] key 个数 key… MIN|MAX COUNT n。</summary>
    private static string[] MultiPopArguments(string command, double? timeoutSeconds, string[] keys, string side, int count)
    {
        using var args = RentedArgs<string>.Rent(keys.Length + 7);
        args.Add(command);
        if (timeoutSeconds.HasValue)
        {
            args.Add(timeoutSeconds.Value.ToString("R", CultureInfo.InvariantCulture));
        }

        args.Add(keys.Length.ToString(CultureInfo.InvariantCulture));
        foreach (string key in keys)
        {
            args.Add(key);
        }

        args.Add(side);
        args.Add("COUNT");
        args.Add(count.ToString(CultureInfo.InvariantCulture));
        return args.ToArray();
    }

    /// <summary>ZINTERSTORE / ZUNIONSTORE / ZDIFFSTORE（destination 非空）或 ZINTER / ZUNION / ZDIFF（destination 为空）。</summary>
    private static string[] ZSetOpArguments(
        string command,
        string? destination,
        IReadOnlyList<string> keys,
        IReadOnlyList<double>? weights,
        string? aggregate,
        bool withScores
    )
    {
        using var args = RentedArgs<string>.Rent(8 + keys.Count + (weights?.Count ?? 0));
        args.Add(command);
        if (destination is not null)
        {
            args.Add(destination);
        }

        args.Add(keys.Count.ToString(CultureInfo.InvariantCulture));
        for (int i = 0; i < keys.Count; i++)
        {
            args.Add(keys[i]);
        }

        if (weights is not null)
        {
            args.Add("WEIGHTS");
            foreach (double weight in weights)
            {
                args.Add(weight.ToString("R", CultureInfo.InvariantCulture));
            }
        }

        if (aggregate is not null)
        {
            args.Add("AGGREGATE");
            args.Add(aggregate);
        }

        if (withScores)
        {
            args.Add("WITHSCORES");
        }

        return args.ToArray();
    }
}
