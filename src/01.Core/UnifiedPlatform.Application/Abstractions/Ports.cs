using UnifiedPlatform.Domain.Entities;
using UnifiedPlatform.Domain.Enums;
using UnifiedPlatform.Domain.Events;

namespace UnifiedPlatform.Application.Abstractions;

/// <summary>
/// 전송 프로토콜(WebSocket, QUIC 등)을 추상화한 단일 디바이스 연결 인터페이스
/// </summary>
public interface IClientConnection : IAsyncDisposable
{
    DeviceSession Session { get; }
    bool IsOpen { get; }
    ValueTask EnqueueFrameAsync(FrameChannelType channel, ReadOnlyMemory<byte> payload, CancellationToken ct = default);
}

/// <summary>
/// 로컬 서버 노드 내 다중 디바이스 세션 및 토픽(방) 구독 관리 포트
/// </summary>
public interface IConnectionRegistry
{
    void RegisterConnection(IClientConnection connection);
    void UnregisterConnection(Guid connectionId);

    IReadOnlyCollection<IClientConnection> GetUserConnections(string userId);
    IClientConnection? GetDeviceConnection(string userId, string deviceId);

    void SubscribeTopic(string topic, Guid connectionId);
    void UnsubscribeTopic(string topic, Guid connectionId);
    void UnsubscribeAllTopics(Guid connectionId);

    IReadOnlyCollection<IClientConnection> GetTopicSubscribers(string topic);
    IReadOnlyCollection<string> GetTopicSubscriberUserIds(string topic) =>
        GetTopicSubscribers(topic)
            .Select(c => c.Session.UserId)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();
    int TotalClusterConnections => TotalLocalConnections;
    int TotalLocalConnections { get; }
    int TotalActiveRooms { get; }
    long TotalTopicSubscriptions { get; }
}

/// <summary>
/// 실시간 서버 운영 메트릭 수집 포트 (부하 테스트 오버헤드 최소화를 위한 Lock-Free 원자 카운터 기반)
/// </summary>
public interface IServerMetricsCollector
{
    void RecordConnectionOpened();
    void RecordConnectionClosed();
    void RecordInboundFrame(FrameChannelType channel, int payloadBytes);
    void RecordOutboundDispatch(int recipientCount, int payloadBytes);
    void RecordChatMessagePersisted(double latencyMs);
    void RecordBackplanePublish();
    void RecordBackplaneReceived();
    void RecordError();
}

/// <summary>
/// 영속성 배치 라이터 대기 큐 상태 조회용 선택적 포트
/// </summary>
public interface IPersistenceQueueMetrics
{
    int PendingWriteQueueCount { get; }
}

/// <summary>
/// 다중 서버 클러스터 백플레인 포트
/// </summary>
public interface IClusterBackplane
{
    string ProviderName { get; }
    void BindLocalDispatcher(Func<ClusterEnvelope, CancellationToken, ValueTask> handler);
    ValueTask PublishAsync(ClusterEnvelope envelope, CancellationToken ct = default);
}

/// <summary>
/// 토픽/파티션별 순차 오프셋 발급 및 영속 이벤트 로그 저장소 포트
/// </summary>
public interface IEventLogStore
{
    ValueTask<StreamEvent> AppendEventAsync(
        string topic,
        int partitionId,
        string eventType,
        string senderId,
        string deviceId,
        string nodeId,
        string payloadJson,
        CancellationToken ct = default);

    ValueTask<IReadOnlyList<StreamEvent>> ReadAfterOffsetAsync(
        string topic,
        int partitionId,
        long afterOffset,
        int maxCount = 100,
        CancellationToken ct = default);
}

/// <summary>
/// 디바이스별 및 컨슈머 그룹별 처리 완료 오프셋 커밋 저장소 포트
/// </summary>
public interface IOffsetCommitStore
{
    ValueTask CommitOffsetAsync(string consumerGroup, string topic, int partitionId, long offset, CancellationToken ct = default);
    ValueTask<long> GetCommittedOffsetAsync(string consumerGroup, string topic, int partitionId, CancellationToken ct = default);
}

/// <summary>
/// 다중 노드 환경에서 채팅방별 사용자 읽음 오프셋(워터마크)을 공유하는 저장소 포트
/// </summary>
public interface IReadReceiptStore
{
    ValueTask<long> UpdateReadOffsetAsync(string roomId, string userId, long readUpToOffset, CancellationToken ct = default);
    ValueTask<IReadOnlyDictionary<string, long>> GetRoomReadOffsetsAsync(string roomId, CancellationToken ct = default);
}

/// <summary>
/// 대용량 파일 바이너리 저장소 포트 (Local/NAS 또는 S3/MinIO 어댑터로 DI 교체)
/// </summary>
public interface IFileStorageProvider
{
    string ProviderName { get; }

    ValueTask<string> CreateUploadSessionAsync(
        string uploadId,
        string storageKey,
        string contentType,
        CancellationToken ct = default);

    ValueTask<long> AppendChunkAsync(
        FileUploadSession session,
        long offset,
        Stream chunkStream,
        long chunkLength,
        string? expectedChunkSha256 = null,
        CancellationToken ct = default);

    ValueTask CompleteUploadAsync(
        FileUploadSession session,
        CancellationToken ct = default);

    ValueTask<StoredFileReadResult?> OpenReadStreamAsync(
        string storageKey,
        CancellationToken ct = default);
}

public sealed record StoredFileReadResult(
    Stream Stream,
    long TotalLength,
    string ContentType,
    DateTimeOffset LastModified
) : IAsyncDisposable
{
    public ValueTask DisposeAsync() => Stream.DisposeAsync();
}

/// <summary>
/// 다중 서버 노드 간 청크 업로드 진행 상태 공유 저장소 포트
/// </summary>
public interface IUploadSessionStore
{
    ValueTask SaveSessionAsync(FileUploadSession session, CancellationToken ct = default);
    ValueTask<FileUploadSession?> GetSessionAsync(string uploadId, CancellationToken ct = default);
}

/// <summary>
/// Coturn / STUN / TURN 임시 자격 증명(HMAC-SHA1 REST API / RFC 5769) 발급 포트
/// </summary>
public interface ITurnCredentialProvider
{
    IceServersResponse IssueCredentials(string userId, TimeSpan? ttl = null);
}

public sealed record IceServersResponse(
    string Username,
    string Password,
    int TtlSeconds,
    DateTimeOffset ExpiresAt,
    IReadOnlyList<IceServerConfig> IceServers
);

public sealed record IceServerConfig(
    IReadOnlyList<string> Urls,
    string? Username = null,
    string? Credential = null
);

/// <summary>
/// 활성 WebRTC 통화/화면 공유 세션 상태 저장소 포트
/// </summary>
public interface IWebRtcCallSessionStore
{
    ValueTask UpsertAsync(WebRtcCallSession session, CancellationToken ct = default);
    ValueTask<WebRtcCallSession?> GetAsync(string callId, CancellationToken ct = default);
    ValueTask<IReadOnlyList<WebRtcCallSession>> GetByRoomAsync(string roomId, CancellationToken ct = default);
    ValueTask<WebRtcCallSession?> GetActiveByRoomAsync(string roomId, CancellationToken ct = default);
}
