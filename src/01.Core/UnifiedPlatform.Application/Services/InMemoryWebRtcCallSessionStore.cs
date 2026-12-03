using System.Collections.Concurrent;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Entities;

namespace UnifiedPlatform.Application.Services;

public sealed class InMemoryWebRtcCallSessionStore : IWebRtcCallSessionStore
{
    private readonly ConcurrentDictionary<string, WebRtcCallSession> _sessions = new();

    public ValueTask UpsertAsync(WebRtcCallSession session, CancellationToken ct = default)
    {
        _sessions[session.CallId] = session;
        return ValueTask.CompletedTask;
    }

    public ValueTask<WebRtcCallSession?> GetAsync(string callId, CancellationToken ct = default)
    {
        _sessions.TryGetValue(callId, out var session);
        return ValueTask.FromResult(session);
    }

    public ValueTask<IReadOnlyList<WebRtcCallSession>> GetByRoomAsync(string roomId, CancellationToken ct = default)
    {
        var list = _sessions.Values
            .Where(s => string.Equals(s.RoomId, roomId, StringComparison.OrdinalIgnoreCase))
            .OrderByDescending(s => s.UpdatedAt)
            .ToArray();

        return ValueTask.FromResult<IReadOnlyList<WebRtcCallSession>>(list);
    }

    public ValueTask<WebRtcCallSession?> GetActiveByRoomAsync(string roomId, CancellationToken ct = default)
    {
        var cutoff = DateTimeOffset.UtcNow.AddHours(-6);
        var active = _sessions.Values
            .Where(s => string.Equals(s.RoomId, roomId, StringComparison.OrdinalIgnoreCase)
                        && (s.State == WebRtcCallState.Ringing || s.State == WebRtcCallState.Connected)
                        && s.UpdatedAt >= cutoff)
            .OrderByDescending(s => s.UpdatedAt)
            .FirstOrDefault();

        return ValueTask.FromResult(active);
    }
}
