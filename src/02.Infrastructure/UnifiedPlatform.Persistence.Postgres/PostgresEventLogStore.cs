using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Contracts;
using UnifiedPlatform.Domain.Entities;

namespace UnifiedPlatform.Persistence.Postgres;

/// <summary>
/// 다중 노드 환경에서도 원자적 토픽 오프셋 발급, 그룹 커밋 기반 내구성 보장 COPY 적재,
/// 컨슈머 오프셋 커밋, 방 단위 읽음 오프셋(워터마크) 및 청크 업로드 세션을 제공하는 PostgreSQL 저장소
/// </summary>
public sealed class PostgresEventLogStore : BackgroundService, IEventLogStore, IOffsetCommitStore, IReadReceiptStore, IUploadSessionStore, IPersistenceQueueMetrics, IAsyncDisposable
{
    private sealed record PendingEventWrite(StreamEvent Event, TaskCompletionSource<bool> CommitTcs);

    private readonly NpgsqlDataSource _dataSource;
    private readonly ILogger<PostgresEventLogStore> _logger;
    private readonly Channel<PendingEventWrite> _writeQueue;

    public int PendingWriteQueueCount => _writeQueue.Reader.CanCount ? _writeQueue.Reader.Count : 0;

    public PostgresEventLogStore(string connectionString, ILogger<PostgresEventLogStore> logger)
    {
        _dataSource = NpgsqlDataSource.Create(connectionString);
        _logger = logger;
        _writeQueue = Channel.CreateBounded<PendingEventWrite>(new BoundedChannelOptions(100_000)
        {
            FullMode = BoundedChannelFullMode.Wait
        });
    }

    public async Task InitializeSchemaAsync(CancellationToken ct = default)
    {
        const string sql = @"
            CREATE TABLE IF NOT EXISTS stream_events (
                global_id      BIGSERIAL PRIMARY KEY,
                topic          VARCHAR(128) NOT NULL,
                partition_id   INT NOT NULL DEFAULT 0,
                topic_offset   BIGINT NOT NULL,
                event_type     VARCHAR(32) NOT NULL,
                sender_id      VARCHAR(128) NOT NULL,
                device_id      VARCHAR(128) NOT NULL,
                node_id        VARCHAR(128) NOT NULL,
                payload        JSONB NOT NULL,
                created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE (topic, partition_id, topic_offset)
            );

            CREATE INDEX IF NOT EXISTS idx_stream_events_topic_offset
                ON stream_events (topic, partition_id, topic_offset);

            CREATE TABLE IF NOT EXISTS topic_offset_sequences (
                topic          VARCHAR(128) NOT NULL,
                partition_id   INT NOT NULL DEFAULT 0,
                current_offset BIGINT NOT NULL,
                updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (topic, partition_id)
            );

            INSERT INTO topic_offset_sequences (topic, partition_id, current_offset, updated_at)
            SELECT topic, partition_id, COALESCE(MAX(topic_offset), 0), NOW()
            FROM stream_events
            GROUP BY topic, partition_id
            ON CONFLICT (topic, partition_id)
            DO UPDATE SET current_offset = GREATEST(topic_offset_sequences.current_offset, EXCLUDED.current_offset);

            CREATE TABLE IF NOT EXISTS consumer_offsets (
                consumer_group   VARCHAR(128) NOT NULL,
                topic            VARCHAR(128) NOT NULL,
                partition_id     INT NOT NULL DEFAULT 0,
                committed_offset BIGINT NOT NULL,
                updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (consumer_group, topic, partition_id)
            );

            CREATE TABLE IF NOT EXISTS room_read_receipts (
                room_id            VARCHAR(128) NOT NULL,
                user_id            VARCHAR(128) NOT NULL,
                read_up_to_offset  BIGINT NOT NULL,
                updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (room_id, user_id)
            );

            CREATE TABLE IF NOT EXISTS file_upload_sessions (
                upload_id            VARCHAR(64) PRIMARY KEY,
                room_id              VARCHAR(128) NOT NULL,
                user_id              VARCHAR(128) NOT NULL,
                device_id            VARCHAR(128) NOT NULL,
                original_file_name   VARCHAR(512) NOT NULL,
                content_type         VARCHAR(128) NOT NULL,
                total_size           BIGINT NOT NULL,
                chunk_size           INT NOT NULL,
                uploaded_bytes       BIGINT NOT NULL,
                storage_key          VARCHAR(1024) NOT NULL,
                provider_upload_id   VARCHAR(512) NULL,
                status               INT NOT NULL,
                created_at           TIMESTAMPTZ NOT NULL,
                updated_at           TIMESTAMPTZ NOT NULL,
                expected_file_sha256 VARCHAR(128) NULL
            );

            ALTER TABLE file_upload_sessions
                ADD COLUMN IF NOT EXISTS expected_file_sha256 VARCHAR(128) NULL;";

        await using var cmd = _dataSource.CreateCommand(sql);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private async ValueTask<long> AllocateNextTopicOffsetAsync(string topic, int partitionId, CancellationToken ct)
    {
        const string sql = @"
            INSERT INTO topic_offset_sequences (topic, partition_id, current_offset, updated_at)
            VALUES ($1, $2, 1, NOW())
            ON CONFLICT (topic, partition_id)
            DO UPDATE SET
                current_offset = topic_offset_sequences.current_offset + 1,
                updated_at = NOW()
            RETURNING current_offset;";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(topic);
        cmd.Parameters.AddWithValue(partitionId);

        var result = await cmd.ExecuteScalarAsync(ct);
        return result is long l ? l : Convert.ToInt64(result ?? 1L);
    }

    public async ValueTask<StreamEvent> AppendEventAsync(
        string topic,
        int partitionId,
        string eventType,
        string senderId,
        string deviceId,
        string nodeId,
        string payloadJson,
        CancellationToken ct = default)
    {
        // 다중 노드 간 오프셋 충돌/역전을 방지하기 위해 DB 행 잠금 기반 원자적 시퀀스로 오프셋 채번
        long nextOffset = await AllocateNextTopicOffsetAsync(topic, partitionId, ct);
        var enrichedJson = InjectOffsetIntoJson(payloadJson, nextOffset);

        var ev = new StreamEvent(
            GlobalId: nextOffset,
            Topic: topic,
            PartitionId: partitionId,
            TopicOffset: nextOffset,
            EventType: eventType,
            SenderId: senderId,
            DeviceId: deviceId,
            NodeId: nodeId,
            PayloadJson: enrichedJson,
            CreatedAt: DateTimeOffset.UtcNow);

        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        await _writeQueue.Writer.WriteAsync(new PendingEventWrite(ev, tcs), ct);

        // 그룹 커밋 COPY 완료까지 대기하여 브로드캐스트 직후 ReadAfterOffsetAsync 조회 시 누락 방지
        await tcs.Task.WaitAsync(ct);
        return ev;
    }

    private static string InjectOffsetIntoJson(string rawJson, long offset)
    {
        var parsed = JsonSerializer.Deserialize(rawJson, PlatformJsonContext.Default.OutboundControlMessage);
        if (parsed is null) return rawJson;
        return JsonSerializer.Serialize(parsed with { Offset = offset }, PlatformJsonContext.Default.OutboundControlMessage);
    }

    public async ValueTask<IReadOnlyList<StreamEvent>> ReadAfterOffsetAsync(
        string topic,
        int partitionId,
        long afterOffset,
        int maxCount = 100,
        CancellationToken ct = default)
    {
        const string sql = @"
            SELECT global_id, topic, partition_id, topic_offset, event_type, sender_id, device_id, node_id, payload::text, created_at
            FROM stream_events
            WHERE topic = $1 AND partition_id = $2 AND topic_offset > $3
            ORDER BY topic_offset ASC
            LIMIT $4";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(topic);
        cmd.Parameters.AddWithValue(partitionId);
        cmd.Parameters.AddWithValue(afterOffset);
        cmd.Parameters.AddWithValue(maxCount);

        var list = new List<StreamEvent>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            list.Add(new StreamEvent(
                GlobalId: reader.GetInt64(0),
                Topic: reader.GetString(1),
                PartitionId: reader.GetInt32(2),
                TopicOffset: reader.GetInt64(3),
                EventType: reader.GetString(4),
                SenderId: reader.GetString(5),
                DeviceId: reader.GetString(6),
                NodeId: reader.GetString(7),
                PayloadJson: reader.GetString(8),
                CreatedAt: reader.GetFieldValue<DateTimeOffset>(9)
            ));
        }

        return list;
    }

    public async ValueTask CommitOffsetAsync(string consumerGroup, string topic, int partitionId, long offset, CancellationToken ct = default)
    {
        const string sql = @"
            INSERT INTO consumer_offsets (consumer_group, topic, partition_id, committed_offset, updated_at)
            VALUES ($1, $2, $3, $4, NOW())
            ON CONFLICT (consumer_group, topic, partition_id)
            DO UPDATE SET
                committed_offset = GREATEST(consumer_offsets.committed_offset, EXCLUDED.committed_offset),
                updated_at = NOW()";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(consumerGroup);
        cmd.Parameters.AddWithValue(topic);
        cmd.Parameters.AddWithValue(partitionId);
        cmd.Parameters.AddWithValue(offset);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<long> GetCommittedOffsetAsync(string consumerGroup, string topic, int partitionId, CancellationToken ct = default)
    {
        const string sql = @"
            SELECT COALESCE(committed_offset, 0)
            FROM consumer_offsets
            WHERE consumer_group = $1 AND topic = $2 AND partition_id = $3";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(consumerGroup);
        cmd.Parameters.AddWithValue(topic);
        cmd.Parameters.AddWithValue(partitionId);

        var result = await cmd.ExecuteScalarAsync(ct);
        return result is long l ? l : Convert.ToInt64(result ?? 0L);
    }

    public async ValueTask<long> UpdateReadOffsetAsync(string roomId, string userId, long readUpToOffset, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(roomId) || string.IsNullOrWhiteSpace(userId) || readUpToOffset <= 0)
            return 0L;

        const string sql = @"
            INSERT INTO room_read_receipts (room_id, user_id, read_up_to_offset, updated_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (room_id, user_id)
            DO UPDATE SET
                read_up_to_offset = GREATEST(room_read_receipts.read_up_to_offset, EXCLUDED.read_up_to_offset),
                updated_at = NOW()
            RETURNING read_up_to_offset;";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(roomId);
        cmd.Parameters.AddWithValue(userId);
        cmd.Parameters.AddWithValue(readUpToOffset);

        var result = await cmd.ExecuteScalarAsync(ct);
        return result is long l ? l : Convert.ToInt64(result ?? readUpToOffset);
    }

    public async ValueTask<IReadOnlyDictionary<string, long>> GetRoomReadOffsetsAsync(string roomId, CancellationToken ct = default)
    {
        var map = new Dictionary<string, long>(StringComparer.OrdinalIgnoreCase);
        if (string.IsNullOrWhiteSpace(roomId)) return map;

        const string sql = @"
            SELECT user_id, read_up_to_offset
            FROM room_read_receipts
            WHERE LOWER(room_id) = LOWER($1);";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(roomId);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            map[reader.GetString(0)] = reader.GetInt64(1);
        }

        return map;
    }

    public async ValueTask SaveSessionAsync(FileUploadSession s, CancellationToken ct = default)
    {
        const string sql = @"
            INSERT INTO file_upload_sessions (
                upload_id, room_id, user_id, device_id, original_file_name, content_type,
                total_size, chunk_size, uploaded_bytes, storage_key, provider_upload_id, status, created_at, updated_at, expected_file_sha256
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)
            ON CONFLICT (upload_id)
            DO UPDATE SET
                uploaded_bytes = EXCLUDED.uploaded_bytes,
                provider_upload_id = EXCLUDED.provider_upload_id,
                status = EXCLUDED.status,
                updated_at = EXCLUDED.updated_at,
                expected_file_sha256 = EXCLUDED.expected_file_sha256";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(s.UploadId);
        cmd.Parameters.AddWithValue(s.RoomId);
        cmd.Parameters.AddWithValue(s.UserId);
        cmd.Parameters.AddWithValue(s.DeviceId);
        cmd.Parameters.AddWithValue(s.OriginalFileName);
        cmd.Parameters.AddWithValue(s.ContentType);
        cmd.Parameters.AddWithValue(s.TotalSize);
        cmd.Parameters.AddWithValue(s.ChunkSize);
        cmd.Parameters.AddWithValue(s.UploadedBytes);
        cmd.Parameters.AddWithValue(s.StorageKey);
        cmd.Parameters.AddWithValue((object?)s.ProviderUploadId ?? DBNull.Value);
        cmd.Parameters.AddWithValue((int)s.Status);
        cmd.Parameters.AddWithValue(s.CreatedAt);
        cmd.Parameters.AddWithValue(s.UpdatedAt);
        cmd.Parameters.AddWithValue((object?)s.ExpectedFileSha256 ?? DBNull.Value);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<FileUploadSession?> GetSessionAsync(string uploadId, CancellationToken ct = default)
    {
        const string sql = @"
            SELECT upload_id, room_id, user_id, device_id, original_file_name, content_type,
                   total_size, chunk_size, uploaded_bytes, storage_key, provider_upload_id, status, created_at, updated_at, expected_file_sha256
            FROM file_upload_sessions
            WHERE upload_id = $1";

        await using var cmd = _dataSource.CreateCommand(sql);
        cmd.Parameters.AddWithValue(uploadId);

        await using var reader = await cmd.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct)) return null;

        return new FileUploadSession(
            UploadId: reader.GetString(0),
            RoomId: reader.GetString(1),
            UserId: reader.GetString(2),
            DeviceId: reader.GetString(3),
            OriginalFileName: reader.GetString(4),
            ContentType: reader.GetString(5),
            TotalSize: reader.GetInt64(6),
            ChunkSize: reader.GetInt32(7),
            UploadedBytes: reader.GetInt64(8),
            StorageKey: reader.GetString(9),
            ProviderUploadId: reader.IsDBNull(10) ? null : reader.GetString(10),
            Status: (UploadSessionStatus)reader.GetInt32(11),
            CreatedAt: reader.GetFieldValue<DateTimeOffset>(12),
            UpdatedAt: reader.GetFieldValue<DateTimeOffset>(13),
            ExpectedFileSha256: reader.IsDBNull(14) ? null : reader.GetString(14)
        );
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batch = new List<PendingEventWrite>(500);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (batch.Count == 0)
                {
                    if (!await _writeQueue.Reader.WaitToReadAsync(stoppingToken))
                        break;
                }

                while (batch.Count < 500 && _writeQueue.Reader.TryRead(out var item))
                {
                    batch.Add(item);
                }

                if (batch.Count > 0)
                {
                    await BulkCopyBatchAsync(batch, stoppingToken);
                    foreach (var item in batch)
                    {
                        item.CommitTcs.TrySetResult(true);
                    }
                    batch.Clear();
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                foreach (var item in batch)
                {
                    item.CommitTcs.TrySetCanceled(stoppingToken);
                }
                batch.Clear();
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "PostgreSQL COPY 배치 적재 중 오류 발생 (재시도 대기, 건수={Count})", batch.Count);
                await Task.Delay(250, stoppingToken);
            }
        }
    }

    private async Task BulkCopyBatchAsync(List<PendingEventWrite> batch, CancellationToken ct)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        await using var writer = await conn.BeginBinaryImportAsync(
            "COPY stream_events (topic, partition_id, topic_offset, event_type, sender_id, device_id, node_id, payload, created_at) FROM STDIN (FORMAT BINARY)",
            ct);

        foreach (var item in batch)
        {
            var ev = item.Event;
            await writer.StartRowAsync(ct);
            await writer.WriteAsync(ev.Topic, NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(ev.PartitionId, NpgsqlDbType.Integer, ct);
            await writer.WriteAsync(ev.TopicOffset, NpgsqlDbType.Bigint, ct);
            await writer.WriteAsync(ev.EventType, NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(ev.SenderId, NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(ev.DeviceId, NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(ev.NodeId, NpgsqlDbType.Varchar, ct);
            await writer.WriteAsync(ev.PayloadJson, NpgsqlDbType.Jsonb, ct);
            await writer.WriteAsync(ev.CreatedAt, NpgsqlDbType.TimestampTz, ct);
        }

        await writer.CompleteAsync(ct);
    }

    public async ValueTask DisposeAsync()
    {
        _writeQueue.Writer.TryComplete();
        await _dataSource.DisposeAsync();
        base.Dispose();
    }
}
