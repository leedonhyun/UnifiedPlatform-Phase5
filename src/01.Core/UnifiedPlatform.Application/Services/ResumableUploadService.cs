using System.Security.Cryptography;
using System.Text.Json;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Contracts;
using UnifiedPlatform.Domain.Entities;
using UnifiedPlatform.Domain.Events;

namespace UnifiedPlatform.Application.Services;

/// <summary>
/// 대용량 파일 청크 이어올리기(Resumable Upload), SHA-256 무결성 검증 및 완료 브로드캐스트를 조율하는 유스케이스 서비스
/// </summary>
public sealed class ResumableUploadService
{
    public const int DefaultChunkSize = 4 * 1024 * 1024; // 4MB 청크

    private readonly IFileStorageProvider _storage;
    private readonly IUploadSessionStore _sessionStore;
    private readonly IEventLogStore _eventStore;
    private readonly IClusterBackplane _backplane;
    private readonly string _nodeId;

    public ResumableUploadService(
        IFileStorageProvider storage,
        IUploadSessionStore sessionStore,
        IEventLogStore eventStore,
        IClusterBackplane backplane,
        string nodeId)
    {
        _storage = storage;
        _sessionStore = sessionStore;
        _eventStore = eventStore;
        _backplane = backplane;
        _nodeId = nodeId;
    }

    public async ValueTask<ResumableUploadStatusResponse> InitiateAsync(
        InitResumableUploadRequest req,
        CancellationToken ct = default)
    {
        var safeName = Path.GetFileName(req.FileName);
        var uploadId = Guid.NewGuid().ToString("N");
        var contentType = string.IsNullOrWhiteSpace(req.ContentType) ? "application/octet-stream" : req.ContentType;
        var chunkSize = req.PreferredChunkSize is > 0 and <= 32 * 1024 * 1024
            ? req.PreferredChunkSize.Value
            : DefaultChunkSize;

        var storageKey = $"{DateTimeOffset.UtcNow:yyyy/MM/dd}/{uploadId}_{safeName}";
        var providerUploadId = await _storage.CreateUploadSessionAsync(uploadId, storageKey, contentType, ct);

        var expectedSha = string.IsNullOrWhiteSpace(req.ExpectedFileSha256)
            ? null
            : req.ExpectedFileSha256.Trim().ToLowerInvariant();

        var now = DateTimeOffset.UtcNow;
        var session = new FileUploadSession(
            UploadId: uploadId,
            RoomId: req.RoomId,
            UserId: string.IsNullOrWhiteSpace(req.UserId) ? "anonymous" : req.UserId,
            DeviceId: req.DeviceId,
            OriginalFileName: safeName,
            ContentType: contentType,
            TotalSize: req.TotalSize,
            ChunkSize: chunkSize,
            UploadedBytes: 0,
            StorageKey: storageKey,
            ProviderUploadId: providerUploadId,
            Status: UploadSessionStatus.InProgress,
            CreatedAt: now,
            UpdatedAt: now,
            ExpectedFileSha256: expectedSha);

        await _sessionStore.SaveSessionAsync(session, ct);
        await PublishProgressAsync(session, "STARTED", ct);

        return ToStatusResponse(session);
    }

    public async ValueTask<ResumableUploadStatusResponse?> GetStatusAsync(string uploadId, CancellationToken ct = default)
    {
        var session = await _sessionStore.GetSessionAsync(uploadId, ct);
        return session is null ? null : ToStatusResponse(session);
    }

    public async ValueTask<ResumableUploadStatusResponse> UploadChunkAsync(
        string uploadId,
        long offset,
        Stream chunkStream,
        long chunkLength,
        string? expectedChunkSha256 = null,
        CancellationToken ct = default)
    {
        var session = await _sessionStore.GetSessionAsync(uploadId, ct)
            ?? throw new KeyNotFoundException($"업로드 세션을 찾을 수 없습니다: {uploadId}");

        if (session.IsCompleted)
            return ToStatusResponse(session);

        if (offset != session.UploadedBytes)
            throw new InvalidOperationException($"오프셋 불일치: 서버 기준={session.UploadedBytes}, 요청={offset}");

        var normalizedChunkSha = string.IsNullOrWhiteSpace(expectedChunkSha256)
            ? null
            : expectedChunkSha256.Trim().ToLowerInvariant();

        var newUploadedBytes = await _storage.AppendChunkAsync(
            session,
            offset,
            chunkStream,
            chunkLength,
            normalizedChunkSha,
            ct);

        var updatedSession = session with
        {
            UploadedBytes = newUploadedBytes,
            UpdatedAt = DateTimeOffset.UtcNow
        };

        if (newUploadedBytes >= session.TotalSize)
        {
            await _storage.CompleteUploadAsync(updatedSession, ct);

            // 전체 파일 SHA-256 해시 계산 및 기대 해시 검증
            string? verifiedFileSha256 = null;
            await using (var readBack = await _storage.OpenReadStreamAsync(updatedSession.StorageKey, ct))
            {
                if (readBack is not null)
                {
                    var hashBytes = await SHA256.HashDataAsync(readBack.Stream, ct);
                    verifiedFileSha256 = Convert.ToHexStringLower(hashBytes);
                }
            }

            if (!string.IsNullOrEmpty(updatedSession.ExpectedFileSha256) &&
                !string.Equals(updatedSession.ExpectedFileSha256, verifiedFileSha256, StringComparison.OrdinalIgnoreCase))
            {
                updatedSession = updatedSession with { Status = UploadSessionStatus.Aborted };
                await _sessionStore.SaveSessionAsync(updatedSession, ct);
                throw new InvalidDataException(
                    $"전체 파일 SHA-256 무결성 검증 실패: expected={updatedSession.ExpectedFileSha256}, actual={verifiedFileSha256}");
            }

            updatedSession = updatedSession with { Status = UploadSessionStatus.Completed };
            await _sessionStore.SaveSessionAsync(updatedSession, ct);

            var downloadUrl = $"/api/files/download/{Uri.EscapeDataString(uploadId)}";
            var linkPayload = JsonSerializer.Serialize(
                new FileLinkPayload(
                    updatedSession.OriginalFileName,
                    updatedSession.TotalSize,
                    downloadUrl,
                    _storage.ProviderName,
                    verifiedFileSha256),
                PlatformJsonContext.Default.FileLinkPayload);

            var msg = new OutboundControlMessage(
                Type: "FILE_LINK",
                Room: updatedSession.RoomId,
                From: updatedSession.UserId,
                DeviceId: updatedSession.DeviceId,
                Node: _nodeId,
                Data: linkPayload,
                Ts: DateTimeOffset.UtcNow);

            var rawJson = JsonSerializer.Serialize(msg, PlatformJsonContext.Default.OutboundControlMessage);
            var saved = await _eventStore.AppendEventAsync(
                updatedSession.RoomId,
                0,
                "FILE_LINK",
                updatedSession.UserId,
                updatedSession.DeviceId,
                _nodeId,
                rawJson,
                ct);

            var finalJson = JsonSerializer.Serialize(
                msg with { Offset = saved.TopicOffset },
                PlatformJsonContext.Default.OutboundControlMessage);

            await _backplane.PublishAsync(
                new ClusterEnvelope(_nodeId, ClusterEnvelopeKind.TopicBroadcast, updatedSession.RoomId, JsonPayload: finalJson),
                ct);
            await PublishProgressAsync(updatedSession with { ExpectedFileSha256 = verifiedFileSha256 }, "COMPLETED", ct);

            return ToStatusResponse(updatedSession, downloadUrl, saved.TopicOffset, verifiedFileSha256);
        }

        await _sessionStore.SaveSessionAsync(updatedSession, ct);
        await PublishProgressAsync(updatedSession, "UPLOADING", ct);
        return ToStatusResponse(updatedSession);
    }

    public async ValueTask<(FileUploadSession Session, StoredFileReadResult File)?> OpenDownloadAsync(
        string uploadId,
        CancellationToken ct = default)
    {
        var session = await _sessionStore.GetSessionAsync(uploadId, ct);
        if (session is null || !session.IsCompleted) return null;

        var file = await _storage.OpenReadStreamAsync(session.StorageKey, ct);
        if (file is null) return null;

        return (session, file);
    }

    private async ValueTask PublishProgressAsync(FileUploadSession session, string state, CancellationToken ct)
    {
        var pct = session.TotalSize > 0
            ? Math.Round(Math.Clamp((double)session.UploadedBytes / session.TotalSize * 100.0, 0.0, 100.0), 1)
            : 0.0;

        var progressPayload = JsonSerializer.Serialize(
            new FileUploadProgressPayload(
                UploadId: session.UploadId,
                FileName: session.OriginalFileName,
                TotalSize: session.TotalSize,
                UploadedBytes: session.UploadedBytes,
                Percent: pct,
                StorageProvider: _storage.ProviderName,
                State: state,
                Sha256: session.ExpectedFileSha256),
            PlatformJsonContext.Default.FileUploadProgressPayload);

        var msg = new OutboundControlMessage(
            Type: "FILE_PROGRESS",
            Room: session.RoomId,
            From: session.UserId,
            DeviceId: session.DeviceId,
            Node: _nodeId,
            Data: progressPayload,
            Ts: DateTimeOffset.UtcNow);

        var json = JsonSerializer.Serialize(msg, PlatformJsonContext.Default.OutboundControlMessage);
        await _backplane.PublishAsync(
            new ClusterEnvelope(_nodeId, ClusterEnvelopeKind.TopicBroadcast, session.RoomId, JsonPayload: json),
            ct);
    }

    public async ValueTask NotifyUploadStateAsync(string uploadId, string state, CancellationToken ct = default)
    {
        var session = await _sessionStore.GetSessionAsync(uploadId, ct);
        if (session is null) return;
        await PublishProgressAsync(session, state, ct);
    }

    private ResumableUploadStatusResponse ToStatusResponse(
        FileUploadSession s,
        string? downloadUrl = null,
        long? eventOffset = null,
        string? verifiedSha256 = null)
    {
        var url = downloadUrl ?? (s.IsCompleted ? $"/api/files/download/{Uri.EscapeDataString(s.UploadId)}" : null);
        return new ResumableUploadStatusResponse(
            UploadId: s.UploadId,
            RoomId: s.RoomId,
            FileName: s.OriginalFileName,
            TotalSize: s.TotalSize,
            ChunkSize: s.ChunkSize,
            UploadedBytes: s.UploadedBytes,
            IsCompleted: s.IsCompleted,
            StorageProvider: _storage.ProviderName,
            DownloadUrl: url,
            EventOffset: eventOffset,
            VerifiedFileSha256: verifiedSha256 ?? s.ExpectedFileSha256);
    }
}
