using UnifiedPlatform.Domain.Enums;

namespace UnifiedPlatform.Domain.Entities;

/// <summary>
/// 한 명의 사용자(UserId)가 접속한 개별 물리 디바이스 세션 정보
/// </summary>
public sealed record DeviceSession(
    Guid ConnectionId,
    string UserId,
    string DeviceId,
    string DeviceName,
    DevicePlatform Platform,
    string NodeId,
    DateTimeOffset ConnectedAt
);
