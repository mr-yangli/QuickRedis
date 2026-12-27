using System.Globalization;
using QuickRedis.Internal;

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
    public ValueTask<RedisValue> XAddAsync(
        string key,
        IEnumerable<KeyValuePair<string, RedisValueInput>> entries,
        string? id,
        StreamTrimOptions? trim,
        bool noMkStream = false,
        CancellationToken cancellationToken = default
    )
    {
        if (entries is null)
        {
            return ValueTask.FromException<RedisValue>(new ArgumentNullException(nameof(entries)));
        }

        if (TrimValidationError(trim) is { } trimError)
        {
            return ValueTask.FromException<RedisValue>(trimError);
        }

        RedisValueInput[] arguments = XAddArguments(key, entries, id ?? "*", trim, noMkStream, out int header);
        if (arguments.Length == header)
        {
            return ValueTask.FromException<RedisValue>(new ArgumentException("XADD 至少需要一个 field/value 对", nameof(entries)));
        }

        return ExecuteScalarInputsValueAsync(arguments, key, true, cancellationToken);
    }

    /// <summary>XTRIM 按 MAXLEN/MINID 裁剪（MINID 需 Redis 6.2+，LIMIT 需 6.2+）。</summary>
    public ValueTask<long> XTrimAsync(string key, StreamTrimOptions trim, CancellationToken cancellationToken = default)
    {
        if (TrimValidationError(trim) is { } trimError)
        {
            return ValueTask.FromException<long>(trimError);
        }

        var args = StackArgs.Of<RedisValueInput>("XTRIM", key);
        args.Advance(WriteTrimArgs(args.Free, trim));
        return ExecuteInputsSpanInt64Async(key, true, cancellationToken, args.Written);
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
        var args = StackArgs.Of<string>("XPENDING", key, group);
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

        RedisResult result = await ExecuteResultSpanAsync(args.Written, key, false, false, cancellationToken);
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

        // 头部 + ID 数组 + 可选修饰：修饰先攒在栈上，最后与 ID 数组拼成精确数组。
        var tail = StackArgs.Of<string>();
        if (idleMs.HasValue)
        {
            tail.Add("IDLE");
            tail.Add(idleMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (timeUnixMs.HasValue)
        {
            tail.Add("TIME");
            tail.Add(timeUnixMs.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (retryCount.HasValue)
        {
            tail.Add("RETRYCOUNT");
            tail.Add(retryCount.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (force)
        {
            tail.Add("FORCE");
        }

        if (justId)
        {
            tail.Add("JUSTID");
        }

        RedisResult result = await ExecuteResultAsync(
            Concat(idArray, tail.Written, "XCLAIM", key, group, consumer, minIdleMs.ToString(CultureInfo.InvariantCulture)),
            key,
            true,
            false,
            cancellationToken
        );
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
        var args = StackArgs.Of<string>(
            "XAUTOCLAIM",
            key,
            group,
            consumer,
            minIdleMs.ToString(CultureInfo.InvariantCulture),
            start
        );
        if (count.HasValue)
        {
            args.Add("COUNT");
            args.Add(count.Value.ToString(CultureInfo.InvariantCulture));
        }

        if (justId)
        {
            args.Add("JUSTID");
        }

        RedisResult result = await ExecuteResultSpanAsync(args.Written, key, true, false, cancellationToken);
        RedisResult[] parts = result.IsArray ? result.AsArray() : [];
        if (parts.Length < 2 || !parts[1].IsArray)
        {
            // 绝不能当成"游标已归零、没有条目"：消费者循环 while(cursor!="0-0") 会就此收工并静默丢掉待认领的消息。
            // 条目段必须是数组——真回复恒为 [cursor, entries[, deleted]]。
            throw new RedisException($"XAUTOCLAIM 回复结构异常（期望至少 2 段且第二段为数组，实际 {parts.Length} 段）");
        }

        string[] deleted = parts.Length >= 3 && parts[2].IsArray
            ? QuickRedisClient.ToStrings(parts[2])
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
    public ValueTask<bool> XGroupSetIdAsync(string key, string group, string id, CancellationToken cancellationToken = default) =>
        ExecuteScalarBooleanAsync(["XGROUP", "SETID", key, group, id], key, true, cancellationToken);

    /// <summary>XGROUP CREATECONSUMER：显式创建消费者（不存在时）。</summary>
    public ValueTask<bool> XGroupCreateConsumerAsync(string key, string group, string consumer, CancellationToken cancellationToken = default) =>
        ExecuteScalarBooleanAsync(["XGROUP", "CREATECONSUMER", key, group, consumer], key, true, cancellationToken);

    /// <summary>XGROUP DELCONSUMER：删除消费者，返回其待确认条目数。</summary>
    public ValueTask<long> XGroupDelConsumerAsync(string key, string group, string consumer, CancellationToken cancellationToken = default) =>
        ExecuteScalarInt64Async(["XGROUP", "DELCONSUMER", key, group, consumer], key, true, cancellationToken);

    /// <summary>XGROUP DESTROY：删除消费者组，返回被删除的组数。</summary>
    public ValueTask<long> XGroupDestroyAsync(string key, string group, CancellationToken cancellationToken = default) =>
        ExecuteScalarInt64Async(["XGROUP", "DESTROY", key, group], key, true, cancellationToken);

    /// <summary>XSETID：重设流的最后 ID（不删除条目）。</summary>
    public ValueTask<bool> XSetIdAsync(string key, string lastId, CancellationToken cancellationToken = default) =>
        ExecuteScalarBooleanAsync(["XSETID", key, lastId], key, true, cancellationToken);

    /// <summary>把 XADD/XTRIM 的裁剪参数（MAXLEN/MINID、~、LIMIT）写进 target，返回写入个数；调用方随后 Advance。</summary>
    private static int AppendTrimArgs(Span<RedisValueInput> target, StreamTrimOptions? trim)
    {
        if (trim is null)
        {
            return 0;
        }

        if (TrimValidationError(trim) is { } error)
        {
            throw error;
        }

        return WriteTrimArgs(target, trim);
    }

    private static ArgumentException? TrimValidationError(StreamTrimOptions? trim)
    {
        if (trim is null)
        {
            return null;
        }

        bool hasMaxLen = trim.MaxLen.HasValue;
        bool hasMinId = trim.MinId is not null;
        if (hasMaxLen == hasMinId)
        {
            return new ArgumentException("MAXLEN 与 MINID 必须二选一", nameof(trim));
        }

        if (trim.Limit.HasValue && !trim.Approximate)
        {
            return new ArgumentException("LIMIT 只在近似裁剪（~）时有效", nameof(trim));
        }

        return null;
    }

    private static int WriteTrimArgs(Span<RedisValueInput> target, StreamTrimOptions? trim)
    {
        if (trim is null)
        {
            return 0;
        }

        bool hasMaxLen = trim.MaxLen.HasValue;
        int count = 0;
        target[count++] = hasMaxLen ? "MAXLEN" : "MINID";
        if (trim.Approximate)
        {
            target[count++] = "~";
        }

        target[count++] = hasMaxLen
            ? trim.MaxLen!.Value.ToString(CultureInfo.InvariantCulture)
            : trim.MinId!;
        if (trim.Limit.HasValue)
        {
            target[count++] = "LIMIT";
            target[count++] = trim.Limit.Value.ToString(CultureInfo.InvariantCulture);
        }

        return count;
    }
}
