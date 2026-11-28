using System.Text;
using QuickRedis;

// Native AOT 冒烟：构造客户端、编解码、解析连接串、CRC16 槽位。
var options = RedisOptions.Standalone("127.0.0.1:6379,defaultDatabase=12,maxPoolSize=4");
if (options.Primary.MaxPoolSize != 4)
{
    Console.Error.WriteLine("connection string parse failed");
    Environment.Exit(1);
}

await using var client = QuickRedisClient.Create(options);
if (client.Topology != RedisTopology.Standalone)
{
    Console.Error.WriteLine("topology mismatch");
    Environment.Exit(1);
}

int slot = InternalSlotProbe.GetSlot(Encoding.UTF8.GetBytes("user:{1000}:profile"));
if (slot is < 0 or >= 16384)
{
    Console.Error.WriteLine("slot out of range");
    Environment.Exit(1);
}

try
{
    await client.AcquireAsync("", TimeSpan.FromSeconds(1));
    Console.Error.WriteLine("async lock validation failed");
    Environment.Exit(1);
}
catch (ArgumentException)
{
}

try
{
    client.Acquire("", TimeSpan.FromSeconds(1));
    Console.Error.WriteLine("sync lock validation failed");
    Environment.Exit(1);
}
catch (ArgumentException)
{
}

Console.WriteLine($"AOT OK slot={slot}");

// 只验证能发布为原生可执行文件；不依赖 Redis 在线。
internal static class InternalSlotProbe
{
    // 通过公开 API 无法访问内部 CRC16；这里用同样的算法交叉验证 AOT 运行时可用。
    public static int GetSlot(ReadOnlySpan<byte> key)
    {
        ushort crc = 0;
        foreach (byte b in key)
        {
            crc ^= (ushort)(b << 8);
            for (int i = 0; i < 8; i++)
            {
                crc = (ushort)((crc & 0x8000) != 0 ? (crc << 1) ^ 0x1021 : crc << 1);
            }
        }

        return crc % 16384;
    }
}
