using System.Collections.Concurrent;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Entities;

namespace UnifiedPlatform.Persistence.InMemory;

/// <summary>
/// Phase 1 로컬/단독 실행용 원자적 오프셋 발급기 및 이벤트 로그 저장소
/// (Phase 2에서 PostgreSQL COPY + stream_events 테이블 구현체로 교체/병행 가능)
/// </summary>
public sealed class InMemoryEventLogStore : IEventLogStore
{
    private long _globalSequence;
    private readonly ConcurrentDictionary<string, TopicPartitionLog> _logs = new();

    public ValueTask<StreamEvent> AppendEventAsync(
        string topic,
        int partitionId,
        string eventType,
        string senderId,
        string deviceId,
        string nodeId,
        string payloadJson,
        CancellationToken ct = default)
    {
        var key = $"{topic}:{partitionId}";
        var log = _logs.GetOrAdd(key, _ => new TopicPartitionLog());
        var ev = log.Append(
            Interlocked.Increment(ref _globalSequence),
            topic,
            partitionId,
            eventType,
            senderId,
            deviceId,
            nodeId,
            payloadJson);

        return ValueTask.FromResult(ev);
    }

    public ValueTask<IReadOnlyList<StreamEvent>> ReadAfterOffsetAsync(
        string topic,
        int partitionId,
        long afterOffset,
        int maxCount = 100,
        CancellationToken ct = default)
    {
        var key = $"{topic}:{partitionId}";
        if (!_logs.TryGetValue(key, out var log))
            return ValueTask.FromResult<IReadOnlyList<StreamEvent>>(Array.Empty<StreamEvent>());

        return ValueTask.FromResult(log.ReadAfter(afterOffset, maxCount));
    }

    private sealed class TopicPartitionLog
    {
        private readonly Lock _lock = new(); // .NET 9/10 System.Threading.Lock
        private readonly List<StreamEvent> _events = new();
        private long _nextOffset;

        public StreamEvent Append(
            long globalId,
            string topic,
            int partitionId,
            string eventType,
            string senderId,
            string deviceId,
            string nodeId,
            string payloadJson)
        {
            lock (_lock)
            {
                var offset = ++_nextOffset;
                var ev = new StreamEvent(
                    globalId,
                    topic,
                    partitionId,
                    offset,
                    eventType,
                    senderId,
                    deviceId,
                    nodeId,
                    payloadJson,
                    DateTimeOffset.UtcNow);
                _events.Add(ev);
                return ev;
            }
        }

        public IReadOnlyList<StreamEvent> ReadAfter(long afterOffset, int maxCount)
        {
            lock (_lock)
            {
                return _events
                    .Where(e => e.TopicOffset > afterOffset)
                    .Take(maxCount)
                    .ToArray();
            }
        }
    }
}
