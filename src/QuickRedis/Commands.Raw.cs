namespace QuickRedis;

public sealed partial class QuickRedisClient
{
    // ---- 原始命令直通（异步面）-------------------------------------------------------------
    // 与同步面 Execute / ExecuteInputs 一一对应：命令族没封装到时不必等版本，
    // 也便于集群/哨兵下按 key 路由跑任意命令。key 用于定槽，无 key 命令传 string.Empty。
    // 带 ct 的 ExecuteInputsAsync 重载在 QuickRedisClient.cs 的执行管线区（原为私有，现公开）。

    /// <summary>执行任意命令并保留完整回复结构（表用 AsArray，标量用 AsValue）；服务端错误抛 <see cref="RedisServerException"/>。</summary>
    public ValueTask<RedisResult> ExecuteAsync(string key, bool write, params string[] arguments)
    {
        ArgumentNullException.ThrowIfNull(arguments);
        return ExecuteResultAsync(arguments, key, write);
    }

    /// <summary>带取消令牌的重载（params 必须是尾参，故 ct 位于其前）。</summary>
    public ValueTask<RedisResult> ExecuteAsync(string key, bool write, CancellationToken cancellationToken, params string[] arguments)
    {
        ArgumentNullException.ThrowIfNull(arguments);
        return ExecuteResultAsync(arguments, key, write,false, cancellationToken);
    }

    /// <summary>二进制安全的原始命令直通：参数走 <see cref="RedisValueInput"/> 联合类型，不经字符串中转。</summary>
    public ValueTask<RedisResult> ExecuteInputsAsync(string key, bool write, params RedisValueInput[] arguments)
    {
        ArgumentNullException.ThrowIfNull(arguments);
        return ExecuteInputsAsync(key, write, CancellationToken.None, arguments);
    }
}
