using System.Text.Json.Serialization;
using UnifiedPlatform.Application.Abstractions;

namespace UnifiedPlatform.Application.Contracts;

public sealed record InboundControlMessage(
    string Type,
    string Target,
    string? Data = null,
    string? TargetDeviceId = null,
    long LastSeenOffset = 0,
    string? PartitionKey = null,
    string? CallId = null,
    string? TargetUserId = null,
    string? MediaKind = null,
    string? Reason = null
);

public sealed record OutboundControlMessage(
    string Type,
    string? Room = null,
    string? From = null,
    string? DeviceId = null,
    string? Node = null,
    string? Data = null,
    long Offset = 0,
    DateTimeOffset? Ts = null,
    IReadOnlyList<DeviceSummaryDto>? Devices = null,
    string? CallId = null,
    string? CallState = null,
    string? MediaKind = null
);

public sealed record DeviceSummaryDto(
    Guid ConnectionId,
    string DeviceId,
    string DeviceName,
    string Platform,
    string NodeId,
    DateTimeOffset ConnectedAt
);

public sealed record BinaryFileMetadata(
    string Type,
    string RoomId,
    string From,
    string DeviceId,
    string FileName,
    long FileSize,
    string MimeType
);

public sealed record InitResumableUploadRequest(
    string RoomId,
    string UserId,
    string DeviceId,
    string FileName,
    long TotalSize,
    string? ContentType = null,
    int? PreferredChunkSize = null,
    string? ExpectedFileSha256 = null
);

public sealed record ResumableUploadStatusResponse(
    string UploadId,
    string RoomId,
    string FileName,
    long TotalSize,
    int ChunkSize,
    long UploadedBytes,
    bool IsCompleted,
    string StorageProvider,
    string? DownloadUrl = null,
    long? EventOffset = null,
    string? VerifiedFileSha256 = null
);

public sealed record FileLinkPayload(
    string FileName,
    long FileSize,
    string Url,
    string StorageProvider,
    string? Sha256 = null
);

public sealed record BinaryRelayRedirectPayload(
    string Reason,
    long ReceivedBytes,
    long MaxAllowedBytes,
    string RedirectInitEndpoint,
    string RedirectChunkEndpointTemplate
);

/// <summary>
/// .NET 10 NativeAOT 및 고성능 직렬화를 위한 Source Generator 컨텍스트
/// </summary>
[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    PropertyNameCaseInsensitive = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(InboundControlMessage))]
[JsonSerializable(typeof(OutboundControlMessage))]
[JsonSerializable(typeof(DeviceSummaryDto))]
[JsonSerializable(typeof(BinaryFileMetadata))]
[JsonSerializable(typeof(InitResumableUploadRequest))]
[JsonSerializable(typeof(ResumableUploadStatusResponse))]
[JsonSerializable(typeof(FileLinkPayload))]
[JsonSerializable(typeof(BinaryRelayRedirectPayload))]
[JsonSerializable(typeof(IceServersResponse))]
[JsonSerializable(typeof(IceServerConfig))]
[JsonSerializable(typeof(UnifiedPlatform.Domain.Entities.WebRtcCallSession))]
[JsonSerializable(typeof(UnifiedPlatform.Domain.Events.ClusterEnvelope))]
public partial class PlatformJsonContext : JsonSerializerContext
{
}
