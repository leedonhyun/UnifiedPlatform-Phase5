namespace UnifiedPlatform.Domain.Entities;

public enum UploadSessionStatus
{
    InProgress = 0,
    Completed = 1,
    Aborted = 2
}

/// <summary>
/// 다중 노드 환경에서도 청크 단위 이어올리기(Resumable Upload), SHA-256 무결성 검증,
/// Range 이어받기를 무중단으로 추적하기 위한 파일 업로드 세션 도메인 모델
/// </summary>
public sealed record FileUploadSession(
    string UploadId,
    string RoomId,
    string UserId,
    string DeviceId,
    string OriginalFileName,
    string ContentType,
    long TotalSize,
    int ChunkSize,
    long UploadedBytes,
    string StorageKey,
    string? ProviderUploadId,
    UploadSessionStatus Status,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    string? ExpectedFileSha256 = null
)
{
    public bool IsCompleted => Status == UploadSessionStatus.Completed || UploadedBytes >= TotalSize;
}
