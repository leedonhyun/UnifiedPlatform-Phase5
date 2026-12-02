using System.Text.Json;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Contracts;
using UnifiedPlatform.Domain.Events;

namespace UnifiedPlatform.Backplane.Redis;

/// <summary>
/// Redis Pub/Sub 기반 다중 노드 클러스터 백플레인 구현체
/// </summary>
public sealed class RedisClusterBackplane : IClusterBackplane, IAsyncDisposable
{
    private const string ChannelName = "urdep:cluster:events";
    private readonly ConnectionMultiplexer _redis;
    private readonly ISubscriber _subscriber;
    private readonly ILogger<RedisClusterBackplane> _logger;
    private Func<ClusterEnvelope, CancellationToken, ValueTask>? _localDispatcher;

    public string ProviderName => "Redis";

    public RedisClusterBackplane(string connectionString, ILogger<RedisClusterBackplane> logger)
    {
        _logger = logger;
        _redis = ConnectionMultiplexer.Connect(connectionString);
        _subscriber = _redis.GetSubscriber();
    }

    public void BindLocalDispatcher(Func<ClusterEnvelope, CancellationToken, ValueTask> handler)
    {
        _localDispatcher = handler;
        _subscriber.Subscribe(RedisChannel.Literal(ChannelName), async (_, value) =>
        {
            if (value.IsNullOrEmpty || _localDispatcher is null) return;
            try
            {
                var envelope = JsonSerializer.Deserialize((byte[])value!, PlatformJsonContext.Default.ClusterEnvelope);
                if (envelope is not null)
                {
                    await _localDispatcher(envelope, CancellationToken.None);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Redis 백플레인 메시지 역직렬화 오류");
            }
        });
    }

    public async ValueTask PublishAsync(ClusterEnvelope envelope, CancellationToken ct = default)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(envelope, PlatformJsonContext.Default.ClusterEnvelope);
        await _subscriber.PublishAsync(RedisChannel.Literal(ChannelName), bytes);
    }

    public async ValueTask DisposeAsync()
    {
        await _subscriber.UnsubscribeAllAsync();
        await _redis.DisposeAsync();
    }
}
