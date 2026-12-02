namespace UnifiedPlatform.Domain.Entities;

/// <summary>
/// 채팅, 파일 링크, 클립보드, MQ 작업 이벤트를 모두 포괄하는 불변 스트림 레코드 (Kafka/EventLog 모델)
/// </summary>
public sealed record StreamEvent(
    long GlobalId,
    string Topic,
    int PartitionId,
    long TopicOffset,
    string EventType,
    string SenderId,
    string DeviceId,
    string NodeId,
    string PayloadJson,
    DateTimeOffset CreatedAt
);
