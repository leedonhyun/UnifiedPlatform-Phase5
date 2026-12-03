using System.Text.Json.Serialization;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Events;

namespace UnifiedPlatform.Application.Contracts;

public sealed record InboundControlMessage(
    string Type,
    string Target = "",
    string Data = "",
    long LastSeenOffset = 0,
    string? TargetDeviceId = null,
    string? TargetUserId = null,
    string? CallId = null,
    string? MediaKind = null,
    string? Reason = null,
    string? ActiveCallId = null,
    string? ActiveMediaKind = null
);

public sealed record DeviceSummaryDto(
    string ConnectionId,
    string DeviceId,
    string DeviceName,
    string Platform,
    string NodeId,
    DateTimeOffset ConnectedAt
);

public sealed record OutboundControlMessage(
    string Type,
    string? Room = null,
    string? From = null,
    string? DeviceId = null,
    string? Node = null,
    string? Data = null,
    long? Offset = null,
    DateTimeOffset? Ts = null,
    DeviceSummaryDto[]? Devices = null,
    string? CallId = null,
    string? CallState = null,
    string? MediaKind = null,
    string? ActiveCallId = null,
    string? ActiveMediaKind = null,
    int? UnreadCount = null
);

public sealed record BinaryFileMetadata(
    string Type,
    string RoomId,
    string From,
    string DeviceId,
    string FileName,
    long FileSize,
    string MimeType = "application/octet-stream"
);

public sealed record BinaryRelayRedirectPayload(
    string Reason,
    long ReceivedBytes,
    long MaxAllowedBytes,
    string RedirectInitEndpoint,
    string RedirectChunkEndpointTemplate
);

public sealed record InitResumableUploadRequest(
    string RoomId,
    string UserId,
    string DeviceId,
    string FileName,
    long TotalSize,
    string ContentType = "application/octet-stream",
    string? ExpectedFileSha256 = null,
    int? PreferredChunkSize = null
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
    string DownloadUrl,
    string StorageProvider,
    string? Sha256 = null
);

public sealed record DashboardSamplePoint(
    long UnixMs,
    int ActiveConnections,
    int ActiveRooms,
    double InboundMsgsPerSec,
    double OutboundFramesPerSec,
    double PersistAvgMs,
    int PendingWriteQueue,
    double CpuPercent,
    double WorkingSetMb
);

public sealed record FileUploadProgressPayload(
    string UploadId,
    string FileName,
    long TotalSize,
    long UploadedBytes,
    double Percent,
    string StorageProvider,
    string State,
    string? Sha256 = null
);

public sealed record DashboardSnapshotResponse(
    string NodeId,
    int Port,
    string Runtime,
    string PersistenceProvider,
    string BackplaneProvider,
    string StorageProvider,
    DateTimeOffset StartedAt,
    long UptimeSeconds,
    int ActiveConnections,
    int PeakConnections,
    int ActiveRooms,
    long TotalSubscriptions,
    long TotalConnectedEver,
    long TotalDisconnectedEver,
    long TotalInboundFrames,
    long TotalInboundBytes,
    long TotalOutboundFrames,
    long TotalOutboundBytes,
    long TotalChatPersisted,
    int PendingWriteQueue,
    long TotalBackplanePublished,
    long TotalBackplaneReceived,
    long TotalErrors,
    double InboundMsgsPerSec,
    double OutboundFramesPerSec,
    double InboundMbps,
    double OutboundMbps,
    double PersistAvgMs,
    double CpuPercent,
    double WorkingSetMb,
    double ManagedHeapMb,
    int Gen0Collections,
    int Gen1Collections,
    int Gen2Collections,
    int ThreadPoolWorkerThreads,
    int ThreadPoolCompletionPortThreads,
    DashboardSamplePoint[] History
);

[JsonSourceGenerationOptions(
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    PropertyNameCaseInsensitive = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull)]
[JsonSerializable(typeof(InboundControlMessage))]
[JsonSerializable(typeof(OutboundControlMessage))]
[JsonSerializable(typeof(BinaryFileMetadata))]
[JsonSerializable(typeof(BinaryRelayRedirectPayload))]
[JsonSerializable(typeof(InitResumableUploadRequest))]
[JsonSerializable(typeof(ResumableUploadStatusResponse))]
[JsonSerializable(typeof(FileLinkPayload))]
[JsonSerializable(typeof(FileUploadProgressPayload))]
[JsonSerializable(typeof(IceServersResponse))]
[JsonSerializable(typeof(IceServerConfig))]
[JsonSerializable(typeof(DeviceSummaryDto[]))]
[JsonSerializable(typeof(ClusterEnvelope))]
[JsonSerializable(typeof(DashboardSamplePoint))]
[JsonSerializable(typeof(DashboardSnapshotResponse))]
public partial class PlatformJsonContext : JsonSerializerContext;
