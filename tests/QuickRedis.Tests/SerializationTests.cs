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
    public async Task client_interfaces_are_serialization_providers_by_default()
    {
        (RedisSerializeDelegate serialize, RedisDeserializeDelegate deserialize) = UserCodec();
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.Serialize = serialize;
        options.Deserialize = deserialize;
        await using var client = QuickRedisClient.Create(options);

        IRedisSerializationProvider asyncProvider = (IRedisClient)client;
        IRedisSerializationProvider syncProvider = client.Sync;
        Assert.Same(serialize, asyncProvider.Serialize);
        Assert.Same(deserialize, asyncProvider.Deserialize);
        Assert.Same(serialize, syncProvider.Serialize);
        Assert.Same(deserialize, syncProvider.Deserialize);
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
    public async Task extended_string_helpers_roundtrip_sync_and_async()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        (RedisSerializeDelegate serialize, RedisDeserializeDelegate deserialize) = UserCodec();
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.Serialize = serialize;
        options.Deserialize = deserialize;
        await using var client = QuickRedisClient.Create(options);
        string a = K("ext:a"), b = K("ext:b"), c = K("ext:c");
        try
        {
            // 异步面
            Assert.True(await client.SetNxAsync(a, new User(1, "a"), 60));
            Assert.False(await client.SetNxAsync(a, new User(2, "b"), 60));
            Assert.Equal(new User(1, "a"), await client.GetAsync<User>(a));

            Assert.True(await client.SetExAsync(b, new User(2, "b"), TimeSpan.FromMinutes(1)));
            Assert.Equal(new User(2, "b"), await client.GetSetAsync(b, new User(3, "c")));
            Assert.Equal(new User(3, "c"), await client.GetAsync<User>(b));

            await client.MSetAsync<User>(new[]
            {
                new KeyValuePair<string, User>(a, new User(11, "a2")),
                new KeyValuePair<string, User>(b, new User(12, "b2")),
            });
            User?[] many = await client.MGetAsync<User>(new[] { a, b, c });
            Assert.Equal(new User(11, "a2"), many[0]);
            Assert.Equal(new User(12, "b2"), many[1]);
            Assert.Null(many[2]);

            Assert.Equal(new User(99, "new"), await client.GetOrSetAsync(c, () => new User(99, "new"), TimeSpan.FromMinutes(1)));
            Assert.Equal(new User(99, "new"), await client.GetOrSetAsync(c, () => new User(100, "other"))); // 命中不再调用工厂
            Assert.False(await client.MSetNxAsync<User>(new[] { new KeyValuePair<string, User>(a, new User(1, "x")) }));

            // 同步面（先清场，避免与异步面留下的键冲突）
            Assert.Equal(2, await client.DelAsync(a, c));
            Assert.True(client.Sync.SetNx(a, new User(1, "a"), 60));
            Assert.False(client.Sync.SetNx(a, new User(2, "b"), 60));
            Assert.True(client.Sync.SetEx(b, new User(2, "b"), TimeSpan.FromMinutes(1)));
            Assert.Equal(new User(2, "b"), client.Sync.GetSet(b, new User(3, "c")));
            client.Sync.MSet<User>(new[] { new KeyValuePair<string, User>(a, new User(11, "a2")) });
            Assert.Equal(new User(11, "a2"), client.Sync.MGet<User>(new[] { a, c })[0]);
            Assert.Equal(new User(7, "z"), client.Sync.GetOrSet(c, () => new User(7, "z")));
            Assert.False(client.Sync.MSetNx<User>(new[] { new KeyValuePair<string, User>(a, new User(1, "x")) }));
        }
        finally
        {
            await client.DelAsync(a, b, c);
        }
    }

    [Fact]
    public async Task extended_hash_helpers_roundtrip_sync_and_async()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        (RedisSerializeDelegate serialize, RedisDeserializeDelegate deserialize) = UserCodec();
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.Serialize = serialize;
        options.Deserialize = deserialize;
        await using var client = QuickRedisClient.Create(options);
        string hash = K("ext:hash");
        try
        {
            Assert.True(await client.HSetNxAsync(hash, "f1", new User(1, "a")));
            Assert.False(await client.HSetNxAsync(hash, "f1", new User(2, "b")));
            await client.HMSetAsync(hash, new Dictionary<string, User>
            {
                ["f2"] = new User(2, "b"),
                ["f3"] = new User(3, "c"),
            });

            Dictionary<string, User?> got = await client.HMGetAsync<User>(hash, new[] { "f1", "f2", "missing" });
            Assert.Equal(new User(1, "a"), got["f1"]);
            Assert.Equal(new User(2, "b"), got["f2"]);
            Assert.Null(got["missing"]);
            Assert.Equal(3, (await client.HGetAllAsync<User>(hash)).Count);

            // 同步面
            Assert.True(client.Sync.HSetNx(hash, "f4", new User(4, "d")));
            client.Sync.HMSet(hash, new Dictionary<string, User> { ["f5"] = new User(5, "e") });
            Dictionary<string, User?> gotSync = client.Sync.HMGet<User>(hash, new[] { "f4", "f5", "missing" });
            Assert.Equal(new User(4, "d"), gotSync["f4"]);
            Assert.Equal(new User(5, "e"), gotSync["f5"]);
            Assert.Null(gotSync["missing"]);
            Assert.Equal(5, client.Sync.HGetAll<User>(hash).Count);
        }
        finally
        {
            await client.DelAsync(hash);
        }
    }

    [Fact]
    public async Task getdel_helpers_roundtrip_sync_and_async()
    {
        await RedisTestServer.SkipUnlessVersionAsync("6.2"); // GETDEL 是 Redis 6.2+ 命令
        (RedisSerializeDelegate serialize, RedisDeserializeDelegate deserialize) = UserCodec();
        RedisOptions options = RedisOptions.Standalone(RedisTestServer.Connection);
        options.Serialize = serialize;
        options.Deserialize = deserialize;
        await using var client = QuickRedisClient.Create(options);
        string key = K("ext:getdel");
        try
        {
            Assert.True(await client.SetAsync(key, new User(1, "a")));
            Assert.Equal(new User(1, "a"), await client.GetDelAsync<User>(key));
            Assert.Null(await client.GetAsync<User>(key));

            Assert.True(client.Sync.Set(key, new User(2, "b")));
            Assert.Equal(new User(2, "b"), client.Sync.GetDel<User>(key));
            Assert.Null(client.Sync.Get<User>(key));
        }
        finally
        {
            await client.DelAsync(key);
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
