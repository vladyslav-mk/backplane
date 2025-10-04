using System.Buffers.Binary;
using System.Text;

namespace Backplane.Common;

public record ClusterBackplaneMessage
{
    private static readonly Encoding _encoding = Encoding.UTF8;

    public required string SourceId { get; init; }

    public required ClusterBackplaneMessageAction Action { get; init; }

    public long Timestamp { get; private set; } = DateTimeOffset.UtcNow.UtcTicks;

    public byte[] ToByteArray()
    {
        var sourceIdByteCount = _encoding.GetByteCount(SourceId);

        var size =
            sizeof(int) + sourceIdByteCount // SourceId
            + sizeof(long) // Timestamp
            + sizeof(byte) // Action
        ;

        var res = new byte[size];
        var span = res.AsSpan();

        BinaryPrimitives.WriteInt32LittleEndian(span, sourceIdByteCount);
        span = span[sizeof(int)..];
        _encoding.GetBytes(SourceId, span);
        span = span[sourceIdByteCount..];

        BinaryPrimitives.WriteInt64LittleEndian(span, Timestamp);
        span = span[sizeof(long)..];

        span[0] = (byte)Action;
        //span = span[sizeof(byte)..];

        return res;
    }

    public static ClusterBackplaneMessage FromByteArray(byte[]? bytes)
    {
        ArgumentNullException.ThrowIfNull(bytes);

        if (bytes.Length == 0)
            throw new InvalidOperationException("The byte array is empty.");

        var pos = 0;

        var sourceIdByteCount = BinaryPrimitives.ReadInt32LittleEndian(new ReadOnlySpan<byte>(bytes, pos, sizeof(int)));
        pos += sizeof(int);
        var sourceId = _encoding.GetString(bytes, pos, sourceIdByteCount);
        pos += sourceIdByteCount;

        var timestamp = BinaryPrimitives.ReadInt64LittleEndian(new ReadOnlySpan<byte>(bytes, pos, sizeof(long)));
        pos += sizeof(long);

        var action = (ClusterBackplaneMessageAction)bytes[pos];
        //pos += sizeof(byte);

        return new ClusterBackplaneMessage
        {
            Action = action,
            SourceId = sourceId,
            Timestamp = timestamp,
        };
    }

    public bool IsValid()
    {
        if (string.IsNullOrEmpty(SourceId))
            return false;

        if (Timestamp <= 0)
            return false;

        return Action switch
        {
            ClusterBackplaneMessageAction.RefreshToursCache => true,
            _ => false,
        };
    }
}
