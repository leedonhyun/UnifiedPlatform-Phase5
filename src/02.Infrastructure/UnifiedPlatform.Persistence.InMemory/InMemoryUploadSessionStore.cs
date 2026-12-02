using System.Collections.Concurrent;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Entities;

namespace UnifiedPlatform.Persistence.InMemory;

public sealed class InMemoryUploadSessionStore : IUploadSessionStore
{
    private readonly ConcurrentDictionary<string, FileUploadSession> _sessions = new();

    public ValueTask SaveSessionAsync(FileUploadSession session, CancellationToken ct = default)
    {
        _sessions[session.UploadId] = session;
        return ValueTask.CompletedTask;
    }

    public ValueTask<FileUploadSession?> GetSessionAsync(string uploadId, CancellationToken ct = default)
    {
        _sessions.TryGetValue(uploadId, out var session);
        return ValueTask.FromResult(session);
    }
}
