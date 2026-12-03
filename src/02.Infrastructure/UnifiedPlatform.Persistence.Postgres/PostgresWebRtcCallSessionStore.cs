using Microsoft.Extensions.Logging;
using Npgsql;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Entities;

namespace UnifiedPlatform.Persistence.Postgres;

/// <summary>
/// 다중 서버 / 다중 프로세스 환경에서 WebRTC 화상 통화 및 화면 공유 세션 상태를 공유하는 PostgreSQL 저장소
/// </summary>
public sealed class PostgresWebRtcCallSessionStore : IWebRtcCallSessionStore, IAsyncDisposable
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<PostgresWebRtcCallSessionStore> _logger;

    public PostgresWebRtcCallSessionStore(string connectionString, ILogger<PostgresWebRtcCallSessionStore> logger)
    {
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _logger = logger;
    }

    public async Task InitializeSchemaAsync(CancellationToken ct = default)
    {
        const string sql = @"
            CREATE TABLE IF NOT EXISTS webrtc_call_sessions (
                call_id          VARCHAR(128) PRIMARY KEY,
                room_id          VARCHAR(128) NOT NULL,
                caller_user_id   VARCHAR(128) NOT NULL,
                caller_device_id VARCHAR(128) NOT NULL,
                target_user_id   VARCHAR(128) NULL,
                target_device_id VARCHAR(128) NULL,
                media_kind       INT NOT NULL DEFAULT 0,
                state            INT NOT NULL DEFAULT 0,
                created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                end_reason       VARCHAR(256) NULL
            );

            CREATE INDEX IF NOT EXISTS idx_webrtc_call_sessions_room_updated
                ON webrtc_call_sessions (room_id, updated_at DESC);
        ";

        await using var cmd = _dataSource.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask UpsertAsync(WebRtcCallSession session, CancellationToken ct = default)
    {
        const string sql = @"
            INSERT INTO webrtc_call_sessions (
                call_id, room_id, caller_user_id, caller_device_id,
                target_user_id, target_device_id, media_kind, state,
                created_at, updated_at, end_reason
            )
            VALUES (
                @call_id, @room_id, @caller_user_id, @caller_device_id,
                @target_user_id, @target_device_id, @media_kind, @state,
                @created_at, @updated_at, @end_reason
            )
            ON CONFLICT (call_id) DO UPDATE SET
                room_id          = EXCLUDED.room_id,
                caller_user_id   = EXCLUDED.caller_user_id,
                caller_device_id = EXCLUDED.caller_device_id,
                target_user_id   = COALESCE(EXCLUDED.target_user_id, webrtc_call_sessions.target_user_id),
                target_device_id = COALESCE(EXCLUDED.target_device_id, webrtc_call_sessions.target_device_id),
                media_kind       = EXCLUDED.media_kind,
                state            = EXCLUDED.state,
                updated_at       = EXCLUDED.updated_at,
                end_reason       = COALESCE(EXCLUDED.end_reason, webrtc_call_sessions.end_reason);
        ";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("call_id", session.CallId);
        cmd.Parameters.AddWithValue("room_id", session.RoomId);
        cmd.Parameters.AddWithValue("caller_user_id", session.CallerUserId);
        cmd.Parameters.AddWithValue("caller_device_id", session.CallerDeviceId);
        cmd.Parameters.AddWithValue("target_user_id", (object?)session.TargetUserId ?? DBNull.Value);
        cmd.Parameters.AddWithValue("target_device_id", (object?)session.TargetDeviceId ?? DBNull.Value);
        cmd.Parameters.AddWithValue("media_kind", (int)session.MediaKind);
        cmd.Parameters.AddWithValue("state", (int)session.State);
        cmd.Parameters.AddWithValue("created_at", session.CreatedAt);
        cmd.Parameters.AddWithValue("updated_at", session.UpdatedAt);
        cmd.Parameters.AddWithValue("end_reason", (object?)session.EndReason ?? DBNull.Value);

        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<WebRtcCallSession?> GetAsync(string callId, CancellationToken ct = default)
    {
        const string sql = @"
            SELECT call_id, room_id, caller_user_id, caller_device_id,
                   target_user_id, target_device_id, media_kind, state,
                   created_at, updated_at, end_reason
            FROM webrtc_call_sessions
            WHERE call_id = @call_id;
        ";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("call_id", callId);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) return null;

        return MapRow(reader);
    }

    public async ValueTask<IReadOnlyList<WebRtcCallSession>> GetByRoomAsync(string roomId, CancellationToken ct = default)
    {
        const string sql = @"
            SELECT call_id, room_id, caller_user_id, caller_device_id,
                   target_user_id, target_device_id, media_kind, state,
                   created_at, updated_at, end_reason
            FROM webrtc_call_sessions
            WHERE LOWER(room_id) = LOWER(@room_id)
            ORDER BY updated_at DESC;
        ";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("room_id", roomId);

        var list = new List<WebRtcCallSession>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            list.Add(MapRow(reader));
        }
        return list;
    }

    public async ValueTask<WebRtcCallSession?> GetActiveByRoomAsync(string roomId, CancellationToken ct = default)
    {
        const string sql = @"
            SELECT call_id, room_id, caller_user_id, caller_device_id,
                   target_user_id, target_device_id, media_kind, state,
                   created_at, updated_at, end_reason
            FROM webrtc_call_sessions
            WHERE LOWER(room_id) = LOWER(@room_id)
              AND state IN (@ringing, @connected)
              AND updated_at >= @cutoff
            ORDER BY updated_at DESC
            LIMIT 1;
        ";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("room_id", roomId);
        cmd.Parameters.AddWithValue("ringing", (int)WebRtcCallState.Ringing);
        cmd.Parameters.AddWithValue("connected", (int)WebRtcCallState.Connected);
        cmd.Parameters.AddWithValue("cutoff", DateTimeOffset.UtcNow.AddHours(-6));

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) return null;

        return MapRow(reader);
    }

    private static WebRtcCallSession MapRow(NpgsqlDataReader reader) =>
        new(
            CallId: reader.GetString(0),
            RoomId: reader.GetString(1),
            CallerUserId: reader.GetString(2),
            CallerDeviceId: reader.GetString(3),
            TargetUserId: reader.IsDBNull(4) ? null : reader.GetString(4),
            TargetDeviceId: reader.IsDBNull(5) ? null : reader.GetString(5),
            MediaKind: (WebRtcMediaKind)reader.GetInt32(6),
            State: (WebRtcCallState)reader.GetInt32(7),
            CreatedAt: reader.GetFieldValue<DateTimeOffset>(8),
            UpdatedAt: reader.GetFieldValue<DateTimeOffset>(9),
            EndReason: reader.IsDBNull(10) ? null : reader.GetString(10));

    public ValueTask DisposeAsync() => _dataSource.DisposeAsync();
}
