using System.Buffers;
using System.Collections.Concurrent;
using System.Security.Cryptography;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Entities;

namespace UnifiedPlatform.Storage.Local;

/// <summary>
/// 로컬 디스크 및 다중 서버 공유 NAS(SMB/NFS) 기반 청크 이어올리기(SHA-256 검증) 및 Range 이어받기 스토리지 어댑터
/// </summary>
public sealed class LocalDiskFileStorageProvider : IFileStorageProvider
{
    private readonly string _rootPath;
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _fileLocks = new(StringComparer.OrdinalIgnoreCase);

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

    public async ValueTask<string> CreateUploadSessionAsync(
        string uploadId,
        string storageKey,
        string contentType,
        CancellationToken ct = default)
    {
        var fullPath = ResolveSafePath(storageKey);
        var gate = _fileLocks.GetOrAdd(fullPath, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(ct);
        try
        {
            var dir = Path.GetDirectoryName(fullPath);
            if (!string.IsNullOrEmpty(dir))
                Directory.CreateDirectory(dir);

            await using var _ = new FileStream(fullPath, FileMode.Create, FileAccess.Write, FileShare.ReadWrite);
            return uploadId;
        }
        finally
        {
            gate.Release();
        }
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
        var gate = _fileLocks.GetOrAdd(fullPath, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(ct);
        try
        {
            var dir = Path.GetDirectoryName(fullPath);
            if (!string.IsNullOrEmpty(dir))
                Directory.CreateDirectory(dir);

            await using var fs = new FileStream(
                fullPath,
                FileMode.OpenOrCreate,
                FileAccess.Write,
                FileShare.ReadWrite,
                bufferSize: 65536,
                useAsync: true);

            if (fs.Length < offset)
            {
                throw new InvalidOperationException(
                    $"스토리지 파일 오프셋 불일치(공유 경로 확인 필요): diskLength={fs.Length}, expectedOffset={offset}");
            }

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
                    fs.SetLength(offset);
                    await fs.FlushAsync(ct);
                    throw new InvalidDataException($"청크 SHA-256 불일치: expected={expectedChunkSha256}, actual={actualSha}");
                }
            }

            await fs.FlushAsync(ct);
            return fs.Position;
        }
        finally
        {
            gate.Release();
        }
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
            FileShare.ReadWrite,
            bufferSize: 65536,
            useAsync: true);

        return ValueTask.FromResult<StoredFileReadResult?>(
            new StoredFileReadResult(fs, info.Length, "application/octet-stream", info.LastWriteTimeUtc));
    }
}
