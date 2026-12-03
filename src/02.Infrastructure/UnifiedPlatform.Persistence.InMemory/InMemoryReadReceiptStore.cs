using System.Collections.Concurrent;
using UnifiedPlatform.Application.Abstractions;

namespace UnifiedPlatform.Persistence.InMemory;

public sealed class InMemoryReadReceiptStore : IReadReceiptStore
{
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, long>> _roomOffsets =
        new(StringComparer.OrdinalIgnoreCase);

    public ValueTask<long> UpdateReadOffsetAsync(string roomId, string userId, long readUpToOffset, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(roomId) || string.IsNullOrWhiteSpace(userId) || readUpToOffset <= 0)
            return ValueTask.FromResult(0L);

        var userMap = _roomOffsets.GetOrAdd(roomId, _ => new ConcurrentDictionary<string, long>(StringComparer.OrdinalIgnoreCase));
        var updated = userMap.AddOrUpdate(
            userId,
            readUpToOffset,
            (_, prev) => Math.Max(prev, readUpToOffset));

        return ValueTask.FromResult(updated);
    }

    public ValueTask<IReadOnlyDictionary<string, long>> GetRoomReadOffsetsAsync(string roomId, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(roomId) || !_roomOffsets.TryGetValue(roomId, out var userMap))
        {
            return ValueTask.FromResult<IReadOnlyDictionary<string, long>>(new Dictionary<string, long>(StringComparer.OrdinalIgnoreCase));
        }

        var snapshot = new Dictionary<string, long>(userMap, StringComparer.OrdinalIgnoreCase);
        return ValueTask.FromResult<IReadOnlyDictionary<string, long>>(snapshot);
    }
}
