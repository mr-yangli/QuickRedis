using System.Globalization;

namespace QuickRedis;

/// <summary>
/// 流裁剪选项（XADD 的裁剪子句与 XTRIM 共用）。
/// <see cref="MaxLen"/> 与 <see cref="MinId"/> 二选一；<see cref="Limit"/> 只在 approximate 时有效（Redis 6.2+）。
/// </summary>
public sealed record StreamTrimOptions(
    long? MaxLen = null,
    string? MinId = null,
    bool Approximate = true,
    long? Limit = null
);

/// <summary>XPENDING 摘要：待确认总数、最小/最大 ID、各消费者待确认数。</summary>
public sealed record StreamPendingSummary(
    long Count,
    string? MinId,
    string? MaxId,
    (string Consumer, long Count)[] Consumers
);

/// <summary>XPENDING 明细条目。</summary>
public sealed record StreamPendingEntry(string Id, string Consumer, long ElapsedMs, long DeliveryCount);

public sealed partial class QuickRedisClient
{
    // ---- Stream 补充 ----------------------------------------------------------------------

    /// <summary>
    /// XADD 带裁剪与 NOMKSTREAM：trim 给出 MAXLEN/MINID（可带 ~ 与 LIMIT），noMkStream=true 时流不存在则不创建（返回 nil）。
    /// 版本门槛：NOMKSTREAM、MINID、LIMIT 都要 Redis <b>6.2+</b>——在 5.0/6.0 上 NOMKSTREAM 会被当成条目 ID，
    /// 报的是 "Invalid stream ID specified as stream command argument"，跟真实原因毫无关系（实测 5.0.14）。
    /// MAXLEN 本身自 5.0 起可用。
    /// </summary>
    public async ValueTask<RedisValue> XAddAsync(
        string key,
        IEnumerable<KeyValuePair<string, RedisValueInput>> entries,
        string? id,
        StreamTrimOptions? trim,
        bool noMkStream = false,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<RedisValueInput> { "XADD", key };
        if (noMkStream)
        {
            args.Add("NOMKSTREAM");
        }

        AppendTrimArgs(args, trim);
        args.Add(id ?? "*");
        int header = args.Count;
        foreach (KeyValuePair<string, RedisValueInput> entry in entries)
        {
            args.Add(entry.Key);
            args.Add(entry.Value);
        }

        if (args.Count == header)
        {
            throw new ArgumentException("XADD 至少需要一个 field/value 对", nameof(entries));
        }

        return (await ExecuteInputsAsync(key, true, cancellationToken, [.. args])).AsValue();
    }

    /// <summary>XTRIM 按 MAXLEN/MINID 裁剪（MINID 需 Redis 6.2+，LIMIT 需 6.2+）。</summary>
    public async ValueTask<long> XTrimAsync(string key, StreamTrimOptions trim, CancellationToken cancellationToken = default)
    {
        var args = new List<RedisValueInput> { "XTRIM", key };
        AppendTrimArgs(args, trim);
        return (await ExecuteInputsAsync(key, true, cancellationToken, [.. args])).AsValue().ToInt64();
    }

    /// <summary>XPENDING 摘要（不带区间参数）。</summary>
    public async ValueTask<StreamPendingSummary> XPendingAsync(string key, string group, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["XPENDING", key, group], key, false, false, cancellationToken);
        RedisResult[] parts = result.IsArray ? result.AsArray() : [];
        if (parts.Length < 4)
        {
            // 结构不对就是协议错了。返回 Count=0 会让调用方以为"没有待确认"而丢消息，
            // 宁可抛出来让人看见（真回复恒为 [count, min, max, [[consumer,count],…]]）。
            throw new RedisException($"XPENDING 摘要回复结构异常（期望 4 段，实际 {parts.Length} 段）");
        }

        var consumers = new List<(string Consumer, long Count)>();
        if (parts[3].IsArray)
        {
            foreach (RedisResult pair in parts[3].AsArray())
            {
                RedisResult[] kv = pair.AsArray();
                if (kv.Length >= 2)
                {
                    consumers.Add((kv[0].AsValue().ToString(), kv[1].AsValue().ToInt64()));
                }
            }
        }

        return new StreamPendingSummary(
            parts[0].AsValue().ToInt64(),
            parts[1].IsArray ? null : parts[1].AsValue().ToNullableString(),
            parts[2].IsArray ? null : parts[2].AsValue().ToNullableString(),
            [.. consumers]
        );
    }

    /// <summary>
    /// XPENDING 明细：按 ID 区间取待确认条目，可按消费者过滤、按最小空闲时间过滤（IDLE 需 Redis 6.2+）。
    /// </summary>
    public async ValueTask<StreamPendingEntry[]> XPendingAsync(
        string key,
        string group,
        string start,
        string end,
        long count,
        string? consumer = null,
        long? idleMs = null,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<string> { "XPENDING", key, group };
        if (idleMs.HasValue)
        {
            args.Add("IDLE");
            args.Add(idleMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        args.Add(start);
        args.Add(end);
        args.Add(count.ToString(CultureInfo.InvariantCulture));
        if (!string.IsNullOrEmpty(consumer))
        {
            args.Add(consumer);
        }

        RedisResult result = await ExecuteResultAsync([.. args], key, false, false, cancellationToken);
        if (!result.IsArray)
        {
            return [];
        }

        var entries = new List<StreamPendingEntry>();
        foreach (RedisResult item in result.AsArray())
        {
            RedisResult[] parts = item.AsArray();
            if (parts.Length >= 4)
            {
                entries.Add(new StreamPendingEntry(
                    parts[0].AsValue().ToString(),
                    parts[1].AsValue().ToString(),
                    parts[2].AsValue().ToInt64(),
                    parts[3].AsValue().ToInt64()));
            }
        }

        return [.. entries];
    }

    /// <summary>
    /// XCLAIM：把待确认条目转给另一个消费者。justId=true 时只返回 ID（回复元素是标量而非条目表）。
    /// </summary>
    public async ValueTask<RedisResult[]> XClaimAsync(
        string key,
        string group,
        string consumer,
        long minIdleMs,
        IEnumerable<string> ids,
        long? idleMs = null,
        long? timeUnixMs = null,
        long? retryCount = null,
        bool force = false,
        bool justId = false,
        CancellationToken cancellationToken = default
    )
    {
        string[] idArray = ids.ToArray();
        if (idArray.Length == 0)
        {
            throw new ArgumentException("至少需要一个条目 ID", nameof(ids));
        }

        List<string> args =
        [
            "XCLAIM", key, group, consumer, minIdleMs.ToString(CultureInfo.InvariantCulture), .. idArray,
        ];
        if (idleMs.HasValue)
        {
            args.Add("IDLE");
            args.Add(idleMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (timeUnixMs.HasValue)
        {
            args.Add("TIME");
            args.Add(timeUnixMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (retryCount.HasValue)
        {
            args.Add("RETRYCOUNT");
            args.Add(retryCount.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (force)
        {
            args.Add("FORCE");
        }

        if (justId)
        {
            args.Add("JUSTID");
        }

        RedisResult result = await ExecuteResultAsync([.. args], key, true, false, cancellationToken);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>
    /// XAUTOCLAIM（Redis 6.2+）：自动认领空闲超过 minIdleMs 的待确认条目，返回下一轮游标与条目；
    /// Redis 7.0+ 第三个元素是已被删除的 ID 列表（低版本为空）。
    /// </summary>
    public async ValueTask<(string NextCursor, RedisResult[] Entries, string[] DeletedIds)> XAutoClaimAsync(
        string key,
        string group,
        string consumer,
        long minIdleMs,
        string start = "0-0",
        long? count = null,
        bool justId = false,
        CancellationToken cancellationToken = default
    )
    {
        var args = new List<string>
        {
            "XAUTOCLAIM", key, group, consumer, minIdleMs.ToString(CultureInfo.InvariantCulture), start,
        };
        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (justId)
        {
            args.Add("JUSTID");
        }

        RedisResult result = await ExecuteResultAsync([.. args], key, true, false, cancellationToken);
        RedisResult[] parts = result.IsArray ? result.AsArray() : [];
        if (parts.Length < 2 || !parts[1].IsArray)
        {
            // 绝不能当成"游标已归零、没有条目"：消费者循环 while(cursor!="0-0") 会就此收工并静默丢掉待认领的消息。
            // 条目段必须是数组——真回复恒为 [cursor, entries[, deleted]]。
            throw new RedisException($"XAUTOCLAIM 回复结构异常（期望至少 2 段且第二段为数组，实际 {parts.Length} 段）");
        }

        string[] deleted = parts.Length >= 3 && parts[2].IsArray
            ? parts[2].AsArray().Select(x => x.AsValue().ToString()).ToArray()
            : [];
        return (parts[0].AsValue().ToString(), parts[1].IsArray ? parts[1].AsArray() : [], deleted);
    }

    /// <summary>XINFO STREAM：流的长度、首末条目、组数等（扁平 map 数组，用 AsArray 成对取）。</summary>
    public ValueTask<RedisResult> XInfoStreamAsync(string key, CancellationToken cancellationToken = default) =>
        ExecuteResultAsync(["XINFO", "STREAM", key], key, false, false, cancellationToken);

    /// <summary>XINFO GROUPS：各消费者组的待确认数与最后交付 ID。</summary>
    public async ValueTask<RedisResult[]> XInfoGroupsAsync(string key, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["XINFO", "GROUPS", key], key, false, false, cancellationToken);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>XINFO CONSUMERS：组内各消费者的待确认数与空闲时间。</summary>
    public async ValueTask<RedisResult[]> XInfoConsumersAsync(string key, string group, CancellationToken cancellationToken = default)
    {
        RedisResult result = await ExecuteResultAsync(["XINFO", "CONSUMERS", key, group], key, false, false, cancellationToken);
        return result.IsArray ? result.AsArray() : [];
    }

    /// <summary>XGROUP SETID：重设组的最后交付 ID。</summary>
    public async ValueTask<bool> XGroupSetIdAsync(string key, string group, string id, CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["XGROUP", "SETID", key, group, id], key, true, false, cancellationToken)).AsValue().ToBoolean();

    /// <summary>XGROUP CREATECONSUMER：显式创建消费者（不存在时）。</summary>
    public async ValueTask<bool> XGroupCreateConsumerAsync(string key, string group, string consumer, CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["XGROUP", "CREATECONSUMER", key, group, consumer], key, true, false, cancellationToken)).AsValue().ToBoolean();

    /// <summary>XGROUP DELCONSUMER：删除消费者，返回其待确认条目数。</summary>
    public async ValueTask<long> XGroupDelConsumerAsync(string key, string group, string consumer, CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["XGROUP", "DELCONSUMER", key, group, consumer], key, true, false, cancellationToken)).AsValue().ToInt64();

    /// <summary>XGROUP DESTROY：删除消费者组，返回被删除的组数。</summary>
    public async ValueTask<long> XGroupDestroyAsync(string key, string group, CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["XGROUP", "DESTROY", key, group], key, true, false, cancellationToken)).AsValue().ToInt64();

    /// <summary>XSETID：重设流的最后 ID（不删除条目）。</summary>
    public async ValueTask<bool> XSetIdAsync(string key, string lastId, CancellationToken cancellationToken = default) =>
        (await ExecuteResultAsync(["XSETID", key, lastId], key, true, false, cancellationToken)).AsValue().ToBoolean();

    private static void AppendTrimArgs(List<RedisValueInput> args, StreamTrimOptions? trim)
    {
        if (trim is null)
        {
            return;
        }

        bool hasMaxLen = trim.MaxLen.HasValue;
        bool hasMinId = trim.MinId is not null;
        if (hasMaxLen == hasMinId)
        {
            throw new ArgumentException("MAXLEN 与 MINID 必须二选一", nameof(trim));
        }

        if (hasMaxLen)
        {
            args.Add("MAXLEN");
        }
        else
        {
            args.Add("MINID");
        }

        if (trim.Approximate)
        {
            args.Add("~");
        }

        args.Add(trim.MaxLen.HasValue
            ? trim.MaxLen.Value.ToString(CultureInfo.InvariantCulture)
            : trim.MinId!);

        if (trim.Limit.HasValue)
        {
            if (!trim.Approximate)
            {
                throw new ArgumentException("LIMIT 只在近似裁剪（~）时有效", nameof(trim));
            }

            args.Add("LIMIT");
            args.Add(trim.Limit.Value.ToString(CultureInfo.InvariantCulture));
        }
    }
}
