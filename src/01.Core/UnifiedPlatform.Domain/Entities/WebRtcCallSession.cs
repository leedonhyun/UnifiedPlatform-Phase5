namespace UnifiedPlatform.Domain.Entities;

public enum WebRtcCallState
{
    Idle = 0,
    Ringing = 1,
    Connected = 2,
    Ended = 3
}

public enum WebRtcMediaKind
{
    AudioVideo = 0,
    ScreenShare = 1,
    Both = 2
}

/// <summary>
/// 0x03 WebRTC 시그널링 채널 기반 1:1 및 방 단위 화상 통화/화면 공유 세션 상태 모델
/// </summary>
public sealed record WebRtcCallSession(
    string CallId,
    string RoomId,
    string CallerUserId,
    string CallerDeviceId,
    string? TargetUserId,
    string? TargetDeviceId,
    WebRtcMediaKind MediaKind,
    WebRtcCallState State,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    string? EndReason = null
);
