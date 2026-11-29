using System.Text;
using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 序列化配置与泛型便利方法：默认无反射基本类型 + 调用方自定义委托（对象）。
/// </summary>
public class SerializationTests
{
    private sealed record User(int Id, string Name);

    private static readonly string Prefix = $"qr:ser:{Environment.ProcessId}:{Guid.NewGuid():N}:";

    private static string K(string name) => Prefix + name;

    private static (RedisSerializeDelegate Serialize, RedisDeserializeDelegate Deserialize) UserCodec() =>
        (
            (value, _) =>
            {
                var user = (User)value!;
                return Encoding.UTF8.GetBytes($"{user.Id}|{user.Name}");
            },
            (bytes, _) =>
            {
                string[] parts = Encoding.UTF8.GetString(bytes.Span).Split('|', 2);
                return new User(int.Parse(parts[0]), parts[1]);
            }
        );

    [Fact]
    public void default_serializer_handles_primitives_without_reflection()
    {
        Assert.Equal("abc", Encoding.UTF8.GetString(DefaultRedisSerializer.Serialize("abc", typeof(string))));
        Assert.Equal("42", Encoding.UTF8.GetString(DefaultRedisSerializer.Serialize(42, typeof(int))));
        Assert.Equal("1", Encoding.UTF8.GetString(DefaultRedisSerializer.Serialize(true, typeof(bool))));

        Assert.Equal("abc", DefaultRedisSerializer.Deserialize("abc"u8.ToArray(), typeof(string)));
        Assert.Equal(42, DefaultRedisSerializer.Deserialize("42"u8.ToArray(), typeof(int)));
        Assert.Equal(true, DefaultRedisSerializer.Deserialize("1"u8.ToArray(), typeof(bool)));
        Assert.Equal(new byte[] { 1, 2, 3 }, DefaultRedisSerializer.Deserialize(new byte[] { 1, 2, 3 }, typeof(byte[])));
    }

    [Fact]
    public void unsupported_object_throws_with_config_hint()
    {
        NotSupportedException error = Assert.Throws<NotSupportedException>(
            () => DefaultRedisSerializer.Serialize(new User(1, "a"), typeof(User))
        );
        Assert.Contains("请设置 RedisOptions.Serialize / Deserialize", error.Message);
    }

    [Fact]
    public async Task generic_set_get_uses_default_primitives()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string key = K("int");
        try
        {
            Assert.True(await client.SetAsync<int>(key, 42));
            Assert.Equal(42, await client.GetAsync<int>(key));
        }
        finally
        {
            await client.DelAsync(key);
        }
    }

    [Fact]
    public async Task custom_delegates_roundtrip_poco_and_hash()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        (RedisSerializeDelegate serialize, RedisDeserializeDelegate deserialize) = UserCodec();
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.Serialize = serialize;
        options.Deserialize = deserialize;
        await using var client = QuickRedisClient.Create(options);
        string key = K("user");
        string hash = K("user:hash");
        try
        {
            Assert.True(await client.SetAsync(key, new User(7, "alice")));
            Assert.Equal(new User(7, "alice"), await client.GetAsync<User>(key));

            Assert.Equal(1, await client.HSetAsync(hash, "u1", new User(8, "bob")));
            Assert.Equal(new User(8, "bob"), await client.HGetAsync<User>(hash, "u1"));
        }
        finally
        {
            await client.DelAsync(key, hash);
        }
    }

    [Fact]
    public async Task missing_key_returns_default_and_sync_api_roundtrips()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        (RedisSerializeDelegate serialize, RedisDeserializeDelegate deserialize) = UserCodec();
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.Serialize = serialize;
        options.Deserialize = deserialize;
        await using var client = QuickRedisClient.Create(options);
        string missing = K("missing");
        string key = K("sync");
        try
        {
            Assert.Null(await client.GetAsync<User>(missing));

            Assert.True(client.Sync.Set(key, new User(9, "carol")));
            Assert.Equal(new User(9, "carol"), client.Sync.Get<User>(key));
            Assert.Null(client.Sync.Get<User>(missing));
        }
        finally
        {
            await client.DelAsync(missing, key);
        }
    }
}
