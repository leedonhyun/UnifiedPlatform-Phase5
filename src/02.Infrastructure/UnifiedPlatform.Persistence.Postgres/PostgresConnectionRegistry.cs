using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Services;

namespace UnifiedPlatform.Persistence.Postgres;

/// <summary>
/// 다중 서버 / 다중 프로세스(Web Garden) 환경에서 활성 연결 및 토픽 구독 상태를 PostgreSQL로 동기화하는 레지스트리.
/// - 실제 WebSocket/QUIC 파이프(IClientConnection)는 로컬 프로세스 메모리에 유지하여 프레임 전송 지연을 방지
/// - 연결/해제/토픽 구독 메타데이터는 PostgreSQL 테이블에 실시간 반영하여 노드 간 전체 방 구독자(읽음 카운트 등) 및 클러스터 카운트를 일관되게 계산
/// - 노드 비정상 종료 시 고아 세션(Stale Heartbeat)을 백그라운드 워커가 자동 정리
/// </summary>
public sealed class PostgresConnectionRegistry : BackgroundService, IConnectionRegistry, IAsyncDisposable
{
    private readonly InMemoryConnectionRegistry _local = new();
    private readonly NpgsqlDataSource _dataSource;
    private readonly string _nodeId;
    private readonly ILogger<PostgresConnectionRegistry> _logger;

    private readonly ConcurrentDictionary<Guid, IClientConnection> _localIdToConn = new();
    private readonly ConcurrentDictionary<string, CachedUserIds> _roomUserCache = new(StringComparer.OrdinalIgnoreCase);
    private volatile int _clusterConnections;
    private volatile int _clusterActiveRooms;
    private long _clusterTopicSubscriptions;

    private static readonly TimeSpan StaleThreshold = TimeSpan.FromSeconds(45);
    private static readonly TimeSpan HeartbeatInterval = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan RoomUserCacheTtl = TimeSpan.FromMilliseconds(500);

    private sealed record CachedUserIds(IReadOnlyCollection<string> UserIds, DateTimeOffset ExpiresAt);

    public PostgresConnectionRegistry(
        string connectionString,
        string nodeId,
        ILogger<PostgresConnectionRegistry> logger)
    {
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _nodeId = nodeId;
        _logger = logger;
    }

    public int TotalLocalConnections => _local.TotalLocalConnections;

    public int TotalClusterConnections => Math.Max(_local.TotalLocalConnections, _clusterConnections);

    public int TotalActiveRooms => Math.Max(_local.TotalActiveRooms, _clusterActiveRooms);

    public long TotalTopicSubscriptions => Math.Max(_local.TotalTopicSubscriptions, Volatile.Read(ref _clusterTopicSubscriptions));

    public async Task InitializeSchemaAsync(CancellationToken ct = default)
    {
        const string sql = @"
            CREATE TABLE IF NOT EXISTS cluster_connections (
                connection_id  UUID PRIMARY KEY,
                user_id        VARCHAR(128) NOT NULL,
                device_id      VARCHAR(128) NOT NULL,
                device_name    VARCHAR(256) NOT NULL,
                platform       INT NOT NULL DEFAULT 0,
                node_id        VARCHAR(128) NOT NULL,
                connected_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );

            CREATE INDEX IF NOT EXISTS idx_cluster_connections_user
                ON cluster_connections (user_id);

            CREATE INDEX IF NOT EXISTS idx_cluster_connections_node
                ON cluster_connections (node_id, last_heartbeat);

            CREATE TABLE IF NOT EXISTS cluster_topic_subscriptions (
                topic          VARCHAR(256) NOT NULL,
                connection_id  UUID NOT NULL REFERENCES cluster_connections(connection_id) ON DELETE CASCADE,
                user_id        VARCHAR(128) NOT NULL,
                node_id        VARCHAR(128) NOT NULL,
                subscribed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (topic, connection_id)
            );

            CREATE INDEX IF NOT EXISTS idx_cluster_topic_subs_topic
                ON cluster_topic_subscriptions (topic);
        ";

        await using var cmd = _dataSource.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync(ct);

        await RefreshClusterMetricsAsync(ct);
    }

    public void RegisterConnection(IClientConnection connection)
    {
        _local.RegisterConnection(connection);
        _localIdToConn[connection.Session.ConnectionId] = connection;
        var s = connection.Session;

        _ = PersistRegisterConnectionAsync(
            s.ConnectionId,
            s.UserId,
            s.DeviceId,
            s.DeviceName,
            (int)s.Platform,
            s.NodeId,
            s.ConnectedAt);
    }

    public void UnregisterConnection(Guid connectionId)
    {
        _localIdToConn.TryRemove(connectionId, out _);
        _local.UnregisterConnection(connectionId);
        _roomUserCache.Clear();
        _ = PersistUnregisterConnectionAsync(connectionId);
    }

    public IReadOnlyCollection<IClientConnection> GetUserConnections(string userId) =>
        _local.GetUserConnections(userId);

    public IClientConnection? GetDeviceConnection(string userId, string deviceId) =>
        _local.GetDeviceConnection(userId, deviceId);

    public void SubscribeTopic(string topic, Guid connectionId)
    {
        _local.SubscribeTopic(topic, connectionId);
        _roomUserCache.TryRemove(topic, out _);

        var userId = _localIdToConn.TryGetValue(connectionId, out var conn)
            ? conn.Session.UserId
            : "unknown";
        _ = PersistSubscribeTopicAsync(topic, connectionId, userId);
    }

    public void UnsubscribeTopic(string topic, Guid connectionId)
    {
        _local.UnsubscribeTopic(topic, connectionId);
        _roomUserCache.TryRemove(topic, out _);
        _ = PersistUnsubscribeTopicAsync(topic, connectionId);
    }

    public void UnsubscribeAllTopics(Guid connectionId)
    {
        _local.UnsubscribeAllTopics(connectionId);
        _roomUserCache.Clear();
        _ = PersistUnsubscribeAllTopicsAsync(connectionId);
    }

    public IReadOnlyCollection<IClientConnection> GetTopicSubscribers(string topic) =>
        _local.GetTopicSubscribers(topic);

    public IReadOnlyCollection<string> GetTopicSubscriberUserIds(string topic)
    {
        var now = DateTimeOffset.UtcNow;
        if (_roomUserCache.TryGetValue(topic, out var cached) && cached.ExpiresAt > now)
        {
            return cached.UserIds;
        }

        try
        {
            const string sql = @"
                SELECT DISTINCT s.user_id
                FROM cluster_topic_subscriptions s
                INNER JOIN cluster_connections c ON c.connection_id = s.connection_id
                WHERE s.topic = @topic
                  AND c.last_heartbeat >= @cutoff;
            ";

            using var cmd = _dataSource.CreateCommand(sql);
            cmd.Parameters.AddWithValue("topic", topic);
            cmd.Parameters.AddWithValue("cutoff", now.Subtract(StaleThreshold));

            var users = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var uid in ((IConnectionRegistry)_local).GetTopicSubscriberUserIds(topic))
            {
                users.Add(uid);
            }

            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                users.Add(reader.GetString(0));
            }

            var result = users.ToArray();
            _roomUserCache[topic] = new CachedUserIds(result, now.Add(RoomUserCacheTtl));
            return result;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "PostgreSQL 토픽 구독자 조회 실패, 로컬 레지스트리로 폴백합니다. Topic={Topic}", topic);
            return ((IConnectionRegistry)_local).GetTopicSubscriberUserIds(topic);
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(HeartbeatInterval, stoppingToken);
                await SendHeartbeatAndCleanupAsync(stoppingToken);
                await RefreshClusterMetricsAsync(stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "PostgresConnectionRegistry 하트비트/메트릭 갱신 오류");
            }
        }
    }

    private async Task SendHeartbeatAndCleanupAsync(CancellationToken ct)
    {
        var now = DateTimeOffset.UtcNow;
        var cutoff = now.Subtract(StaleThreshold);

        const string sql = @"
            UPDATE cluster_connections
            SET last_heartbeat = @now
            WHERE node_id = @node_id;

            DELETE FROM cluster_connections
            WHERE last_heartbeat < @cutoff;
        ";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("now", now);
        cmd.Parameters.AddWithValue("node_id", _nodeId);
        cmd.Parameters.AddWithValue("cutoff", cutoff);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private async Task RefreshClusterMetricsAsync(CancellationToken ct)
    {
        var cutoff = DateTimeOffset.UtcNow.Subtract(StaleThreshold);

        const string sql = @"
            SELECT
                (SELECT COUNT(*) FROM cluster_connections WHERE last_heartbeat >= @cutoff) AS total_conns,
                (SELECT COUNT(DISTINCT s.topic)
                 FROM cluster_topic_subscriptions s
                 INNER JOIN cluster_connections c ON c.connection_id = s.connection_id
                 WHERE c.last_heartbeat >= @cutoff) AS active_rooms,
                (SELECT COUNT(*)
                 FROM cluster_topic_subscriptions s
                 INNER JOIN cluster_connections c ON c.connection_id = s.connection_id
                 WHERE c.last_heartbeat >= @cutoff) AS total_subs;
        ";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue("cutoff", cutoff);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (await reader.ReadAsync(ct))
        {
            _clusterConnections = reader.GetInt32(0);
            _clusterActiveRooms = reader.GetInt32(1);
            Volatile.Write(ref _clusterTopicSubscriptions, reader.GetInt64(2));
        }
    }

    private async Task PersistRegisterConnectionAsync(
        Guid connectionId,
        string userId,
        string deviceId,
        string deviceName,
        int platform,
        string nodeId,
        DateTimeOffset connectedAt)
    {
        try
        {
            const string sql = @"
                INSERT INTO cluster_connections
                    (connection_id, user_id, device_id, device_name, platform, node_id, connected_at, last_heartbeat)
                VALUES
                    (@connection_id, @user_id, @device_id, @device_name, @platform, @node_id, @connected_at, NOW())
                ON CONFLICT (connection_id) DO UPDATE SET
                    user_id = EXCLUDED.user_id,
                    device_id = EXCLUDED.device_id,
                    device_name = EXCLUDED.device_name,
                    platform = EXCLUDED.platform,
                    node_id = EXCLUDED.node_id,
                    last_heartbeat = NOW();
            ";

            await using var cmd = _dataSource.CreateCommand(sql);
            cmd.Parameters.AddWithValue("connection_id", connectionId);
            cmd.Parameters.AddWithValue("user_id", userId);
            cmd.Parameters.AddWithValue("device_id", deviceId);
            cmd.Parameters.AddWithValue("device_name", deviceName);
            cmd.Parameters.AddWithValue("platform", platform);
            cmd.Parameters.AddWithValue("node_id", nodeId);
            cmd.Parameters.AddWithValue("connected_at", connectedAt);
            await cmd.ExecuteNonQueryAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "PostgreSQL 연결 등록 동기화 실패: {ConnectionId}", connectionId);
        }
    }

    private async Task PersistUnregisterConnectionAsync(Guid connectionId)
    {
        try
        {
            const string sql = "DELETE FROM cluster_connections WHERE connection_id = @connection_id;";
            await using var cmd = _dataSource.CreateCommand(sql);
            cmd.Parameters.AddWithValue("connection_id", connectionId);
            await cmd.ExecuteNonQueryAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "PostgreSQL 연결 해제 동기화 실패: {ConnectionId}", connectionId);
        }
    }

    private async Task PersistSubscribeTopicAsync(string topic, Guid connectionId, string userId)
    {
        try
        {
            const string sql = @"
                INSERT INTO cluster_topic_subscriptions (topic, connection_id, user_id, node_id, subscribed_at)
                VALUES (@topic, @connection_id, @user_id, @node_id, NOW())
                ON CONFLICT (topic, connection_id) DO NOTHING;
            ";

            await using var cmd = _dataSource.CreateCommand(sql);
            cmd.Parameters.AddWithValue("topic", topic);
            cmd.Parameters.AddWithValue("connection_id", connectionId);
            cmd.Parameters.AddWithValue("user_id", userId);
            cmd.Parameters.AddWithValue("node_id", _nodeId);
            await cmd.ExecuteNonQueryAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "PostgreSQL 토픽 구독 동기화 실패: {Topic} / {ConnectionId}", topic, connectionId);
        }
    }

    private async Task PersistUnsubscribeTopicAsync(string topic, Guid connectionId)
    {
        try
        {
            const string sql = "DELETE FROM cluster_topic_subscriptions WHERE topic = @topic AND connection_id = @connection_id;";
            await using var cmd = _dataSource.CreateCommand(sql);
            cmd.Parameters.AddWithValue("topic", topic);
            cmd.Parameters.AddWithValue("connection_id", connectionId);
            await cmd.ExecuteNonQueryAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "PostgreSQL 토픽 구독 해제 동기화 실패: {Topic} / {ConnectionId}", topic, connectionId);
        }
    }

    private async Task PersistUnsubscribeAllTopicsAsync(Guid connectionId)
    {
        try
        {
            const string sql = "DELETE FROM cluster_topic_subscriptions WHERE connection_id = @connection_id;";
            await using var cmd = _dataSource.CreateCommand(sql);
            cmd.Parameters.AddWithValue("connection_id", connectionId);
            await cmd.ExecuteNonQueryAsync();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "PostgreSQL 전체 토픽 구독 해제 동기화 실패: {ConnectionId}", connectionId);
        }
    }

    public async ValueTask DisposeAsync()
    {
        base.Dispose();
        //await base.DisposeAsync();
        await _dataSource.DisposeAsync();
    }
}
