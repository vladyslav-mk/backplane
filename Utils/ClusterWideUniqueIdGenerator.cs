using System.Buffers;

namespace Backplane.Utils;

public static class ClusterWideUniqueIdGenerator
{
    private static readonly string _hexChars = "0123456789ABCDEF";
    private static readonly SpanAction<char, long> _writeToStringMemory = WriteToStringMemory;

    private static readonly long _seed = DateTimeOffset.UtcNow.UtcTicks;
    private static readonly ushort _instanceSalt = ushort.CreateTruncating(Environment.ProcessId);
    private static readonly byte _machineSalt = byte.CreateTruncating(Environment.TickCount);

    private static long _lastId = _seed << 16 + 8 | (long)_instanceSalt << 8 | _machineSalt;

    public static string Next => string.Create(16, Interlocked.Increment(ref _lastId), _writeToStringMemory);

    private static void WriteToStringMemory(Span<char> span, long id)
    {
        span[15] = _hexChars[(int)(id & 0xF)];
        span[14] = _hexChars[(int)(id >> 4 & 0xF)];
        span[13] = _hexChars[(int)(id >> 8 & 0xF)];
        span[12] = _hexChars[(int)(id >> 12 & 0xF)];
        span[11] = _hexChars[(int)(id >> 16 & 0xF)];
        span[10] = _hexChars[(int)(id >> 20 & 0xF)];
        span[9] = _hexChars[(int)(id >> 24 & 0xF)];
        span[8] = _hexChars[(int)(id >> 28 & 0xF)];
        span[7] = _hexChars[(int)(id >> 32 & 0xF)];
        span[6] = _hexChars[(int)(id >> 36 & 0xF)];
        span[5] = _hexChars[(int)(id >> 40 & 0xF)];
        span[4] = _hexChars[(int)(id >> 44 & 0xF)];
        span[3] = _hexChars[(int)(id >> 48 & 0xF)];
        span[2] = _hexChars[(int)(id >> 52 & 0xF)];
        span[1] = _hexChars[(int)(id >> 56 & 0xF)];
        span[0] = _hexChars[(int)(id >> 60 & 0xF)];
    }
}
