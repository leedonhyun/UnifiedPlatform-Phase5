using System.Text.Json;
using Microsoft.Extensions.Logging;
using NATS.Client.Core;
using NATS.Net;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Contracts;
using UnifiedPlatform.Domain.Events;

namespace UnifiedPlatform.Backplane.Nats;

/// <summary>
/// NATS 초저지연 클러스터 백플레인 구현체
/// Subject 규격: urdep.cluster.{Kind}.{TargetKey}
/// </summary>
public sealed class NatsClusterBackplane : IClusterBackplane, IAsyncDisposable
{
    private readonly NatsClient _client;
    private readonly ILogger<NatsClusterBackplane> _logger;
    private readonly CancellationTokenSource _cts = new();
    private readonly SemaphoreSlim _dispatchGate = new(256, 256);
    private Func<ClusterEnvelope, CancellationToken, ValueTask>? _localDispatcher;
    private Task? _subscriptionLoop;

    public string ProviderName => "NATS";

    public NatsClusterBackplane(string natsUrl, ILogger<NatsClusterBackplane> logger)
    {
        _logger = logger;
        var opts = new NatsOpts { Url = natsUrl, Name = "UnifiedPlatform-Node" };
        _client = new NatsClient(opts);
    }

    public void BindLocalDispatcher(Func<ClusterEnvelope, CancellationToken, ValueTask> handler)
    {
        _localDispatcher = handler;
        _subscriptionLoop ??= Task.Run(() => SubscribeWildcardLoopAsync(_cts.Token));
    }

    public async ValueTask PublishAsync(ClusterEnvelope envelope, CancellationToken ct = default)
    {
        var subject = $"urdep.cluster.{envelope.Kind}.{SanitizeSubjectToken(envelope.TargetKey)}";
        var bytes = JsonSerializer.SerializeToUtf8Bytes(envelope, PlatformJsonContext.Default.ClusterEnvelope);
        await _client.PublishAsync(subject, bytes, cancellationToken: ct);
    }

    private async Task SubscribeWildcardLoopAsync(CancellationToken ct)
    {
        try
        {
            await foreach (var msg in _client.SubscribeAsync<byte[]>("urdep.cluster.>", cancellationToken: ct))
            {
                if (msg.Data is null || _localDispatcher is null) continue;

                ClusterEnvelope? envelope;
                try
                {
                    envelope = JsonSerializer.Deserialize(msg.Data, PlatformJsonContext.Default.ClusterEnvelope);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "NATS 백플레인 메시지 역직렬화 오류");
                    continue;
                }

                if (envelope is null) continue;

                await _dispatchGate.WaitAsync(ct);
                _ = DispatchEnvelopeIsolatedAsync(envelope, ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex)
        {
            _logger.LogError(ex, "NATS 백플레인 구독 루프 오류");
        }
    }

    private async Task DispatchEnvelopeIsolatedAsync(ClusterEnvelope envelope, CancellationToken ct)
    {
        try
        {
            if (_localDispatcher is not null)
            {
                await _localDispatcher(envelope, ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested) { }
        catch (Exception ex)
        {
            _logger.LogError(ex, "NATS 백플레인 로컬 디스패치 오류 (Kind={Kind}, Target={Target})", envelope.Kind, envelope.TargetKey);
        }
        finally
        {
            _dispatchGate.Release();
        }
    }

    private static string SanitizeSubjectToken(string token)
        => string.IsNullOrWhiteSpace(token) ? "default" : token.Replace(' ', '_').Replace('.', '_');

    public async ValueTask DisposeAsync()
    {
        await _cts.CancelAsync();
        if (_subscriptionLoop is not null)
        {
            try { await _subscriptionLoop; } catch { }
        }
        await _client.DisposeAsync();
        _dispatchGate.Dispose();
        _cts.Dispose();
    }
}
