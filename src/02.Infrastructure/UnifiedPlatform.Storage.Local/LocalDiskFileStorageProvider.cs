using System.Buffers;
using System.Security.Cryptography;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Entities;

namespace UnifiedPlatform.Storage.Local;

/// <summary>
/// 로컬 디스크 및 공유 NAS(SMB/NFS) 기반 청크 이어올리기(SHA-256 검증) 및 Range 이어받기 스토리지 어댑터
/// </summary>
public sealed class LocalDiskFileStorageProvider : IFileStorageProvider
{
    private readonly string _rootPath;

    public string ProviderName => "LocalDisk";

    public LocalDiskFileStorageProvider(string rootPath)
    {
        _rootPath = Path.GetFullPath(rootPath);
        Directory.CreateDirectory(_rootPath);
    }

    private string ResolveSafePath(string storageKey)
    {
        var normalized = storageKey.Replace('/', Path.DirectorySeparatorChar);
        var combined = Path.GetFullPath(Path.Combine(_rootPath, normalized));
        if (!combined.StartsWith(_rootPath, StringComparison.OrdinalIgnoreCase))
            throw new UnauthorizedAccessException("잘못된 스토리지 경로입니다.");
        return combined;
    }

    public ValueTask<string> CreateUploadSessionAsync(
        string uploadId,
        string storageKey,
        string contentType,
        CancellationToken ct = default)
    {
        var fullPath = ResolveSafePath(storageKey);
        var dir = Path.GetDirectoryName(fullPath);
        if (!string.IsNullOrEmpty(dir))
            Directory.CreateDirectory(dir);

        using var _ = new FileStream(fullPath, FileMode.Create, FileAccess.Write, FileShare.None);
        return ValueTask.FromResult(uploadId);
    }

    public async ValueTask<long> AppendChunkAsync(
        FileUploadSession session,
        long offset,
        Stream chunkStream,
        long chunkLength,
        string? expectedChunkSha256 = null,
        CancellationToken ct = default)
    {
        var fullPath = ResolveSafePath(session.StorageKey);

        await using var fs = new FileStream(
            fullPath,
            FileMode.OpenOrCreate,
            FileAccess.Write,
            FileShare.None,
            bufferSize: 65536,
            useAsync: true);

        fs.Seek(offset, SeekOrigin.Begin);

        using var hasher = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buffer = ArrayPool<byte>.Shared.Rent(65536);
        try
        {
            int read;
            while ((read = await chunkStream.ReadAsync(buffer.AsMemory(0, buffer.Length), ct)) > 0)
            {
                hasher.AppendData(buffer, 0, read);
                await fs.WriteAsync(buffer.AsMemory(0, read), ct);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        if (!string.IsNullOrEmpty(expectedChunkSha256))
        {
            var actualSha = Convert.ToHexStringLower(hasher.GetCurrentHash());
            if (!string.Equals(actualSha, expectedChunkSha256, StringComparison.OrdinalIgnoreCase))
            {
                // 무결성 불일치 시 해당 청크 영역 롤백(Truncate)
                fs.SetLength(offset);
                await fs.FlushAsync(ct);
                throw new InvalidDataException($"청크 SHA-256 불일치: expected={expectedChunkSha256}, actual={actualSha}");
            }
        }

        await fs.FlushAsync(ct);
        return fs.Position;
    }

    public ValueTask CompleteUploadAsync(FileUploadSession session, CancellationToken ct = default)
        => ValueTask.CompletedTask;

    public ValueTask<StoredFileReadResult?> OpenReadStreamAsync(string storageKey, CancellationToken ct = default)
    {
        var fullPath = ResolveSafePath(storageKey);
        if (!File.Exists(fullPath))
            return ValueTask.FromResult<StoredFileReadResult?>(null);

        var info = new FileInfo(fullPath);
        var fs = new FileStream(
            fullPath,
            FileMode.Open,
            FileAccess.Read,
            FileShare.Read,
            bufferSize: 65536,
            useAsync: true);

        return ValueTask.FromResult<StoredFileReadResult?>(
            new StoredFileReadResult(fs, info.Length, "application/octet-stream", info.LastWriteTimeUtc));
    }
}
