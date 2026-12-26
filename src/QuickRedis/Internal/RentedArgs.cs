using System.Buffers;
using System.Runtime.CompilerServices;

namespace QuickRedis.Internal;

/// <summary>
/// 池化的参数缓冲：同步面的变长命令（MSET / HSET / EVAL / LPUSH …）把参数拼进租来的数组，用完即还，
/// 不为参数产生堆分配。容量由调用方按已知的长度一次租足，估不准的先租小一点，写满后翻倍换租。
/// 引用类型元素归还时清空，免得池里攥着调用方的大 value。
/// </summary>
internal ref struct RentedArgs<T>
{
    private T[] _buffer;
    private int _count;

    private RentedArgs(T[] buffer)
    {
        _buffer = buffer;
        _count = 0;
    }

    public static RentedArgs<T> Rent(int capacity) => new(ArrayPool<T>.Shared.Rent(Math.Max(capacity, 4)));

    public int Count => _count;

    /// <summary>已写入的部分；执行命令时传它，租来的剩余容量不外露。</summary>
    public Span<T> Written => _buffer.AsSpan(0, _count);

    /// <summary>剩余容量；给"往尾部续写若干参数"的辅助方法用，写完调 <see cref="Advance"/>。</summary>
    public Span<T> Free => _buffer.AsSpan(_count);

    public void Advance(int count) => _count += count;

    public void Add(T item)
    {
        if (_count == _buffer.Length)
        {
            Grow();
        }

        _buffer[_count++] = item;
    }

    /// <summary>拷成精确大小的数组：异步面的重试路径要把参数留在堆上。</summary>
    public T[] ToArray()
    {
        T[] array = new T[_count];
        Written.CopyTo(array);
        return array;
    }

    private void Grow()
    {
        T[] grown = ArrayPool<T>.Shared.Rent(_buffer.Length * 2);
        _buffer.AsSpan(0, _count).CopyTo(grown);
        ArrayPool<T>.Shared.Return(_buffer, RuntimeHelpers.IsReferenceOrContainsReferences<T>());
        _buffer = grown;
    }

    public void Dispose() =>
        ArrayPool<T>.Shared.Return(_buffer, RuntimeHelpers.IsReferenceOrContainsReferences<T>());
}
