using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace QuickRedis.Internal;

/// <summary>
/// 栈上参数槽的入口：<see cref="Of{T}(ReadOnlySpan{T})"/> 用 params span 收下头部参数，落在栈上。
/// </summary>
internal static class StackArgs
{
    public static StackArgs<T> Of<T>(params scoped ReadOnlySpan<T> items) => new(items);
}

/// <summary>
/// 栈上的参数槽：带可选项的命令（SET / GETEX / XTRIM …）参数个数随分支变化，
/// 又不该为几个引用去堆上建数组——托管类型不能 stackalloc，用内联数组把槽位落在栈上。
/// 最多 <see cref="Capacity"/> 个参数，超出即抛（只给参数个数有上界的命令用）；
/// 个数无上界的（MSET / XADD / EVAL …）用 <see cref="RentedArgs{T}"/>。
/// </summary>
internal ref struct StackArgs<T>
{
    private const int Capacity = 16;

    [InlineArray(Capacity)]
    private struct Slot
    {
        private T _element0;
    }

    private Slot _slot;
    private int _count;

    internal StackArgs(scoped ReadOnlySpan<T> items)
    {
        this = default;
        items.CopyTo(((Span<T>)_slot)[..]);
        _count = items.Length;
    }

    public int Count => _count;

    /// <summary>已写入的部分；执行命令时传它。</summary>
    [UnscopedRef]
    public Span<T> Written => ((Span<T>)_slot)[.._count];

    /// <summary>剩余容量；给"往尾部续写若干参数"的辅助方法用，写完调 <see cref="Advance"/>。</summary>
    [UnscopedRef]
    public Span<T> Free => ((Span<T>)_slot)[_count..];

    public void Add(T item)
    {
        if (_count >= Capacity)
        {
            throw new InvalidOperationException($"栈上参数槽已满（最多 {Capacity} 个）");
        }

        ((Span<T>)_slot)[_count++] = item;
    }

    public void Advance(int count) => _count += count;
}
