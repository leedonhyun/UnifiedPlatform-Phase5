namespace UnifiedPlatform.Domain.Events;

public enum ClusterEnvelopeKind
{
    TopicBroadcast = 1,
    UserAllDevicesPush = 2,
    TargetDeviceDirect = 3,
    SmallBinaryRelay = 4,
    WebRtcSignal = 5,
    TopicWebRtcBroadcast = 6
}

/// <summary>
/// 다중 노드 클러스터 백플레인(NATS / Redis)으로 전파되는 표준 봉투 모델
/// </summary>
public sealed record ClusterEnvelope(
    string SourceNodeId,
    ClusterEnvelopeKind Kind,
    string TargetKey,
    string? SubTargetDeviceId = null,
    string? JsonPayload = null,
    byte[]? BinaryPayload = null
);


