using System.Collections.Concurrent;
using UnifiedPlatform.Application.Abstractions;

namespace UnifiedPlatform.Persistence.InMemory;

public sealed class InMemoryOffsetCommitStore : IOffsetCommitStore
{
    private readonly ConcurrentDictionary<string, long> _offsets = new();

    public ValueTask CommitOffsetAsync(string consumerGroup, string topic, int partitionId, long offset, CancellationToken ct = default)
    {
        var key = $"{consumerGroup}:{topic}:{partitionId}";
        _offsets.AddOrUpdate(key, offset, (_, existing) => Math.Max(existing, offset));
        return ValueTask.CompletedTask;
    }

    public ValueTask<long> GetCommittedOffsetAsync(string consumerGroup, string topic, int partitionId, CancellationToken ct = default)
    {
        var key = $"{consumerGroup}:{topic}:{partitionId}";
        return ValueTask.FromResult(_offsets.GetValueOrDefault(key, 0L));
    }
}
