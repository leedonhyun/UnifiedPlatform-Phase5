using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Events;

namespace UnifiedPlatform.Backplane.InMemory;

/// <summary>
/// 단일 노드 즉시 실행용 루프백 백플레인 (다중 노드 배포 시 NATS / Redis / Postgres 구현체로 DI 교체)
/// </summary>
public sealed class LocalLoopbackBackplane : IClusterBackplane
{
    private Func<ClusterEnvelope, CancellationToken, ValueTask>? _handler;

    public string ProviderName => "LocalLoopback";

    public void BindLocalDispatcher(Func<ClusterEnvelope, CancellationToken, ValueTask> handler)
        => _handler = handler;

    public ValueTask PublishAsync(ClusterEnvelope envelope, CancellationToken ct = default)
        => _handler is not null ? _handler(envelope, ct) : ValueTask.CompletedTask;
}
