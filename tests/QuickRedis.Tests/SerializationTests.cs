using System.Text;
using QuickRedis;

namespace QuickRedis.Tests;

/// <summary>
/// 序列化配置与泛型便利方法：默认无反射基本类型 + 调用方自定义委托（对象）。
/// </summary>
public class SerializationTests
{
    private sealed record User(int Id, string Name);

    private enum BigKind : long
    {
        Negative = -5,
        Large = 5_000_000_000L,
    }

    [Fact]
    public async Task default_serializer_handles_enums_nullables_and_missing()
    {
        await RedisTestServer.SkipUnlessAvailableAsync();
        await using var client = QuickRedisClient.Standalone(RedisTestServer.Connection);
        string e = K("def:enum"), e2 = K("def:enum2"), f = K("def:flags"), g = K("def:nint");
        string h = K("def:ndto"), i = K("def:null"), j = K("def:bigenum");
        try
        {
            // 枚举按底层整数存储（可跨语言/跨版本读）
            Assert.True(await client.SetAsync(e, DayOfWeek.Wednesday));
            Assert.Equal("3", (await client.GetAsync(e)).ToString());
            Assert.Equal(DayOfWeek.Wednesday, await client.GetAsync<DayOfWeek>(e));
            Assert.True(client.Sync.Set(e2, DayOfWeek.Sunday));
            Assert.Equal(DayOfWeek.Sunday, client.Sync.Get<DayOfWeek>(e2));

            // [Flags] 组合值
            Assert.True(await client.SetAsync(f, System.IO.FileAttributes.ReadOnly | System.IO.FileAttributes.Hidden));
            Assert.Equal(System.IO.FileAttributes.ReadOnly | System.IO.FileAttributes.Hidden, await client.GetAsync<System.IO.FileAttributes>(f));

            // long 底层与负值
            Assert.True(await client.SetAsync(j, BigKind.Large));
            Assert.Equal(BigKind.Large, await client.GetAsync<BigKind>(j));
            Assert.True(await client.SetAsync(j, BigKind.Negative));
            Assert.Equal("-5", (await client.GetAsync(j)).ToString());
            Assert.Equal(BigKind.Negative, client.Sync.Get<BigKind>(j));

            // Nullable<T> 走底层类型
            Assert.True(await client.SetAsync(g, 7));
            Assert.Equal(7, await client.GetAsync<int?>(g));
            Assert.Equal(7L, client.Sync.Get<long?>(g));
            Assert.True(await client.SetAsync(h, new DateTimeOffset(2026, 12, 1, 10, 30, 0, TimeSpan.Zero)));
            Assert.Equal(new DateTimeOffset(2026, 12, 1, 10, 30, 0, TimeSpan.Zero), await client.GetAsync<DateTimeOffset?>(h));

            // null 往返：空 bulk 约定为缺失
            Assert.True(await client.SetAsync<string?>(i, null));
            Assert.Null(await client.GetAsync<string>(i));
            Assert.Null(client.Sync.Get<string>(i));
            Assert.Null(await client.GetAsync<int?>(i));

            // 键不存在同样是 default(T)（值类型泛型的 T? 只是可空标注，实际返回默认值）
            Assert.Equal(default, await client.GetAsync<DayOfWeek>(K("def:absent")));
            Assert.Equal(default, client.Sync.Get<DayOfWeek>(K("def:absent")));
        }
        finally
        {
            await client.DelAsync(e, e2, f, g, h, i, j);
        }
    }

    [Fact]
    public void default_serializer_enum_and_nullable_are_reflection_free_on_the_wire()
    {
        // 直接验编解码层：枚举写整数、读回装箱为枚举本身（不是装箱整数），Nullable 走底层类型
        byte[] enumBytes = DefaultRedisSerializer.Serialize(DayOfWeek.Thursday, typeof(DayOfWeek));
        Assert.Equal("4", Encoding.UTF8.GetString(enumBytes));
        Assert.Equal(DayOfWeek.Thursday, (DayOfWeek)DefaultRedisSerializer.Deserialize(enumBytes, typeof(DayOfWeek))!);

        object? nullable = DefaultRedisSerializer.Deserialize("12"u8.ToArray(), typeof(int?));
        Assert.Equal(12, (int)nullable!);
        Assert.Empty(DefaultRedisSerializer.Serialize(null, typeof(int)));
        Assert.Null(DefaultRedisSerializer.Deserialize(ReadOnlyMemory<byte>.Empty, typeof(int?)));
    }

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
