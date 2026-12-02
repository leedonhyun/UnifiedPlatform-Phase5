using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Contracts;
using UnifiedPlatform.Domain.Entities;
using UnifiedPlatform.Domain.Enums;
using UnifiedPlatform.Domain.Events;

namespace UnifiedPlatform.Application.Services;

/// <summary>
/// 전송 프로토콜(WebSocket/QUIC)과 무관하게 다중 채널 프레임을 해석하고
/// 다중 디바이스 라우팅, 오프셋 리플레이, 소용량 릴레이 백프레셔 제어,
/// WebRTC 통화/화면 공유 상태 머신(0x03)을 수행하는 핵심 유스케이스 서비스
/// </summary>
public sealed class UnifiedMessageRouter
{
    public const int MaxFastBinaryRelayBytes = 5 * 1024 * 1024; // 5MB 임계치

    private readonly IConnectionRegistry _registry;
    private readonly IClusterBackplane _backplane;
    private readonly IEventLogStore _eventStore;
    private readonly IOffsetCommitStore? _offsetStore;
    private readonly IWebRtcCallSessionStore? _callStore;
    private readonly string _nodeId;

    // 방(RoomId)별 현재 진행 중인 통화/화면 공유 세션 정보 (중간 입장자 자동 초대용)
    private readonly ConcurrentDictionary<string, ActiveRoomCallInfo> _activeRoomCalls = new(StringComparer.OrdinalIgnoreCase);

    private sealed record ActiveRoomCallInfo(
        string CallId,
        string RoomId,
        string HostUserId,
        string HostDeviceId,
        WebRtcMediaKind MediaKind,
        DateTimeOffset UpdatedAt
    );

    public UnifiedMessageRouter(
        IConnectionRegistry registry,
        IClusterBackplane backplane,
        IEventLogStore eventStore,
        string nodeId,
        IOffsetCommitStore? offsetStore = null,
        IWebRtcCallSessionStore? callStore = null)
    {
        _registry = registry;
        _backplane = backplane;
        _eventStore = eventStore;
        _offsetStore = offsetStore;
        _callStore = callStore;
        _nodeId = nodeId;

        _backplane.BindLocalDispatcher(DispatchFromBackplaneAsync);
    }

    public async ValueTask RouteInboundFrameAsync(
        IClientConnection sender,
        FrameChannelType channel,
        ReadOnlySequence<byte> payload,
        CancellationToken ct = default)
    {
        switch (channel)
        {
            case FrameChannelType.ControlAndChat:
                await HandleControlAndChatAsync(sender, payload, ct);
                break;

            case FrameChannelType.FastBinaryRelay:
                await HandleFastBinaryRelayAsync(sender, payload, ct);
                break;

            case FrameChannelType.WebRtcSignaling:
                await HandleWebRtcSignalingAsync(sender, payload, ct);
                break;

            case FrameChannelType.MessageQueueStream:
                // Phase 5에서 컨슈머 그룹 FETCH/ACK 핸들러 확장 지점
                break;
        }
    }

    private async ValueTask HandleControlAndChatAsync(
        IClientConnection sender,
        ReadOnlySequence<byte> payload,
        CancellationToken ct)
    {
        var json = Encoding.UTF8.GetString(payload);
        var msg = JsonSerializer.Deserialize(json, PlatformJsonContext.Default.InboundControlMessage);
        if (msg is null) return;

        var session = sender.Session;

        switch (msg.Type.ToUpperInvariant())
        {
            case "PING":
                break;

            case "SUBSCRIBE":
                {
                    _registry.SubscribeTopic(msg.Target, session.ConnectionId);

                    long afterOffset = msg.LastSeenOffset;
                    if (afterOffset <= 0 && _offsetStore is not null)
                    {
                        var deviceCursorGroup = $"device:{session.UserId}:{session.DeviceId}";
                        afterOffset = await _offsetStore.GetCommittedOffsetAsync(deviceCursorGroup, msg.Target, 0, ct);
                    }

                    var missedEvents = await _eventStore.ReadAfterOffsetAsync(
                        topic: msg.Target,
                        partitionId: 0,
                        afterOffset: afterOffset,
                        maxCount: 100,
                        ct: ct);

                    foreach (var ev in missedEvents)
                    {
                        await sender.EnqueueFrameAsync(
                            FrameChannelType.ControlAndChat,
                            Encoding.UTF8.GetBytes(ev.PayloadJson),
                            ct);
                    }

                    await PushActiveDevicesToUserAsync(session.UserId, ct);

                    // 방(Room)에 이미 진행 중인 WebRTC 통화/화면 공유가 있다면 새로 입장한 클라이언트에게 0x03으로 현재 활성 통화 정보를 안내
                    if (!string.IsNullOrWhiteSpace(msg.Target) &&
                        _activeRoomCalls.TryGetValue(msg.Target, out var activeCall))
                    {
                        if (!(activeCall.HostUserId == session.UserId && activeCall.HostDeviceId == session.DeviceId))
                        {
                            var activeInvite = new OutboundControlMessage(
                                Type: "CALL_INVITE",
                                Room: msg.Target,
                                From: activeCall.HostUserId,
                                DeviceId: activeCall.HostDeviceId,
                                Node: _nodeId,
                                Ts: DateTimeOffset.UtcNow,
                                CallId: activeCall.CallId,
                                CallState: WebRtcCallState.Connected.ToString(),
                                MediaKind: activeCall.MediaKind.ToString(),
                                ActiveCallId: activeCall.CallId,
                                ActiveMediaKind: activeCall.MediaKind.ToString()
                            );

                            var inviteBytes = Encoding.UTF8.GetBytes(
                                JsonSerializer.Serialize(activeInvite, PlatformJsonContext.Default.OutboundControlMessage));
                            await sender.EnqueueFrameAsync(FrameChannelType.WebRtcSignaling, inviteBytes, ct);
                        }
                    }
                    break;
                }

            case "ACK_OFFSET":
                {
                    if (_offsetStore is not null && msg.LastSeenOffset > 0 && !string.IsNullOrWhiteSpace(msg.Target))
                    {
                        var deviceCursorGroup = $"device:{session.UserId}:{session.DeviceId}";
                        await _offsetStore.CommitOffsetAsync(deviceCursorGroup, msg.Target, 0, msg.LastSeenOffset, ct);
                    }
                    break;
                }

            case "CHAT":
            case "CLIPBOARD":
                {
                    var now = DateTimeOffset.UtcNow;
                    var outMsg = new OutboundControlMessage(
                        Type: msg.Type.ToUpperInvariant(),
                        Room: msg.Target,
                        From: session.UserId,
                        DeviceId: session.DeviceId,
                        Node: _nodeId,
                        Data: msg.Data,
                        Ts: now
                    );

                    var rawJson = JsonSerializer.Serialize(outMsg, PlatformJsonContext.Default.OutboundControlMessage);

                    var saved = await _eventStore.AppendEventAsync(
                        topic: msg.Target,
                        partitionId: 0,
                        eventType: outMsg.Type,
                        senderId: session.UserId,
                        deviceId: session.DeviceId,
                        nodeId: _nodeId,
                        payloadJson: rawJson,
                        ct: ct);

                    var finalJson = JsonSerializer.Serialize(
                        outMsg with { Offset = saved.TopicOffset },
                        PlatformJsonContext.Default.OutboundControlMessage);

                    await _backplane.PublishAsync(
                        new ClusterEnvelope(_nodeId, ClusterEnvelopeKind.TopicBroadcast, msg.Target, JsonPayload: finalJson),
                        ct);
                    break;
                }

            case "DEVICE_DIRECT":
                {
                    var outMsg = new OutboundControlMessage(
                        Type: "DEVICE_DIRECT",
                        From: session.UserId,
                        DeviceId: session.DeviceId,
                        Node: _nodeId,
                        Data: msg.Data,
                        Ts: DateTimeOffset.UtcNow
                    );
                    var rawJson = JsonSerializer.Serialize(outMsg, PlatformJsonContext.Default.OutboundControlMessage);

                    await _backplane.PublishAsync(
                        new ClusterEnvelope(
                            _nodeId,
                            ClusterEnvelopeKind.TargetDeviceDirect,
                            TargetKey: msg.Target,
                            SubTargetDeviceId: msg.TargetDeviceId,
                            JsonPayload: rawJson),
                        ct);
                    break;
                }
        }
    }

    private async ValueTask HandleFastBinaryRelayAsync(
        IClientConnection sender,
        ReadOnlySequence<byte> payload,
        CancellationToken ct)
    {
        if (payload.Length < 4) return;

        Span<byte> lenSpan = stackalloc byte[4];
        payload.Slice(0, 4).CopyTo(lenSpan);
        int metaLen = BinaryPrimitives.ReadInt32BigEndian(lenSpan);
        if (metaLen <= 0 || metaLen > 16_384 || payload.Length < 4 + metaLen) return;

        long rawFileBytes = payload.Length - 4 - metaLen;
        if (rawFileBytes > MaxFastBinaryRelayBytes)
        {
            await SendBinaryRelayRedirectAsync(sender, rawFileBytes, ct);
            return;
        }

        var metaJson = Encoding.UTF8.GetString(payload.Slice(4, metaLen));
        var meta = JsonSerializer.Deserialize(metaJson, PlatformJsonContext.Default.BinaryFileMetadata);
        if (meta is null || string.IsNullOrWhiteSpace(meta.RoomId)) return;

        if (meta.FileSize > MaxFastBinaryRelayBytes)
        {
            await SendBinaryRelayRedirectAsync(sender, meta.FileSize, ct);
            return;
        }

        await _backplane.PublishAsync(
            new ClusterEnvelope(
                _nodeId,
                ClusterEnvelopeKind.SmallBinaryRelay,
                TargetKey: meta.RoomId,
                BinaryPayload: payload.ToArray()),
            ct);
    }

    private async ValueTask SendBinaryRelayRedirectAsync(
        IClientConnection sender,
        long receivedBytes,
        CancellationToken ct)
    {
        var redirectInfo = new BinaryRelayRedirectPayload(
            Reason: "FastBinaryRelay(0x02)는 5MB 이하 파일만 지원합니다. 대용량 청크 업로드 경로로 전환하세요.",
            ReceivedBytes: receivedBytes,
            MaxAllowedBytes: MaxFastBinaryRelayBytes,
            RedirectInitEndpoint: "/api/files/resumable/init",
            RedirectChunkEndpointTemplate: "/api/files/resumable/{uploadId}/chunk");

        var redirectJson = JsonSerializer.Serialize(redirectInfo, PlatformJsonContext.Default.BinaryRelayRedirectPayload);
        var controlMsg = new OutboundControlMessage(
            Type: "BINARY_RELAY_REDIRECT",
            From: "system",
            Node: _nodeId,
            Data: redirectJson,
            Ts: DateTimeOffset.UtcNow);

        var bytes = Encoding.UTF8.GetBytes(
            JsonSerializer.Serialize(controlMsg, PlatformJsonContext.Default.OutboundControlMessage));

        await sender.EnqueueFrameAsync(FrameChannelType.ControlAndChat, bytes, ct);
    }

    private async ValueTask HandleWebRtcSignalingAsync(
        IClientConnection sender,
        ReadOnlySequence<byte> payload,
        CancellationToken ct)
    {
        var json = Encoding.UTF8.GetString(payload);
        var msg = JsonSerializer.Deserialize(json, PlatformJsonContext.Default.InboundControlMessage);
        if (msg is null || string.IsNullOrWhiteSpace(msg.Target)) return;

        var signalType = msg.Type.ToUpperInvariant();
        var now = DateTimeOffset.UtcNow;
        var callId = string.IsNullOrWhiteSpace(msg.CallId) ? Guid.NewGuid().ToString("N")[..12] : msg.CallId;
        var mediaKind = ParseMediaKind(msg.MediaKind);

        WebRtcCallState? resultingState = null;

        switch (signalType)
        {
            case "CALL_INVITE":
                _activeRoomCalls[msg.Target] = new ActiveRoomCallInfo(
                    CallId: callId,
                    RoomId: msg.Target,
                    HostUserId: sender.Session.UserId,
                    HostDeviceId: sender.Session.DeviceId,
                    MediaKind: mediaKind,
                    UpdatedAt: now);
                resultingState = WebRtcCallState.Ringing;
                break;

            case "CALL_ACCEPT":
            case "OFFER":
                _activeRoomCalls.AddOrUpdate(
                    msg.Target,
                    _ => new ActiveRoomCallInfo(
                        CallId: callId,
                        RoomId: msg.Target,
                        HostUserId: sender.Session.UserId,
                        HostDeviceId: sender.Session.DeviceId,
                        MediaKind: mediaKind,
                        UpdatedAt: now),
                    (_, prev) => prev with { UpdatedAt = now });
                resultingState = WebRtcCallState.Connected;
                break;

            case "CALL_HANGUP":
                _activeRoomCalls.TryRemove(msg.Target, out _);
                resultingState = WebRtcCallState.Ended;
                break;

            case "CALL_REJECT":
                resultingState = WebRtcCallState.Ended;
                break;
        }

        if (_callStore is not null)
        {
            var existing = await _callStore.GetAsync(callId, ct);
            switch (signalType)
            {
                case "CALL_INVITE":
                    await _callStore.UpsertAsync(new WebRtcCallSession(
                        CallId: callId,
                        RoomId: msg.Target,
                        CallerUserId: sender.Session.UserId,
                        CallerDeviceId: sender.Session.DeviceId,
                        TargetUserId: msg.TargetUserId,
                        TargetDeviceId: msg.TargetDeviceId,
                        MediaKind: mediaKind,
                        State: WebRtcCallState.Ringing,
                        CreatedAt: now,
                        UpdatedAt: now), ct);
                    break;

                case "CALL_ACCEPT":
                case "OFFER":
                    var baseSession = existing ?? new WebRtcCallSession(
                        CallId: callId,
                        RoomId: msg.Target,
                        CallerUserId: sender.Session.UserId,
                        CallerDeviceId: sender.Session.DeviceId,
                        TargetUserId: msg.TargetUserId,
                        TargetDeviceId: msg.TargetDeviceId,
                        MediaKind: mediaKind,
                        State: WebRtcCallState.Ringing,
                        CreatedAt: now,
                        UpdatedAt: now);

                    await _callStore.UpsertAsync(baseSession with
                    {
                        State = WebRtcCallState.Connected,
                        UpdatedAt= now
                    }, ct);
                    break;

                case "CALL_REJECT":
                case "CALL_HANGUP":
                    if (existing is not null)
                    {
                        await _callStore.UpsertAsync(existing with
                        {
                            State = WebRtcCallState.Ended,
                            UpdatedAt= now,
                            EndReason= msg.Reason ?? signalType
                        }, ct);
                    }
                    break;
            }
        }

        var signalOut = new OutboundControlMessage(
            Type: signalType,
            Room: msg.Target,
            From: sender.Session.UserId,
            DeviceId: sender.Session.DeviceId,
            Node: _nodeId,
            Data: msg.Data,
            Ts: now,
            CallId: callId,
            CallState: resultingState?.ToString(),
            MediaKind: mediaKind.ToString()
        );

        var outJson = JsonSerializer.Serialize(signalOut, PlatformJsonContext.Default.OutboundControlMessage);

        if (!string.IsNullOrWhiteSpace(msg.TargetUserId))
        {
            await _backplane.PublishAsync(
                new ClusterEnvelope(
                    _nodeId,
                    ClusterEnvelopeKind.WebRtcSignal,
                    TargetKey: msg.TargetUserId,
                    SubTargetDeviceId: msg.TargetDeviceId,
                    JsonPayload: outJson),
                ct);
        }
        else
        {
            await _backplane.PublishAsync(
                new ClusterEnvelope(
                    _nodeId,
                    ClusterEnvelopeKind.TopicWebRtcBroadcast,
                    TargetKey: msg.Target,
                    JsonPayload: outJson),
                ct);
        }
    }

    private static WebRtcMediaKind ParseMediaKind(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw)) return WebRtcMediaKind.AudioVideo;
        return raw.ToUpperInvariant() switch
        {
            "SCREEN" or "SCREENSHARE" or "SCREEN_SHARE" => WebRtcMediaKind.ScreenShare,
            "BOTH" => WebRtcMediaKind.Both,
            _ => WebRtcMediaKind.AudioVideo
        };
    }

    public async ValueTask PushActiveDevicesToUserAsync(string userId, CancellationToken ct = default)
    {
        var conns = _registry.GetUserConnections(userId);
        var devices = conns.Select(c => new DeviceSummaryDto(
            c.Session.ConnectionId.ToString(),
            c.Session.DeviceId,
            c.Session.DeviceName,
            c.Session.Platform.ToString(),
            c.Session.NodeId,
            c.Session.ConnectedAt
        )).ToArray();

        var packet = new OutboundControlMessage(
            Type: "DEVICE_LIST",
            Devices: devices,
            Ts: DateTimeOffset.UtcNow
        );

        var bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(packet, PlatformJsonContext.Default.OutboundControlMessage));
        foreach (var conn in conns)
        {
            await conn.EnqueueFrameAsync(FrameChannelType.ControlAndChat, bytes, ct);
        }
    }

    private async ValueTask DispatchFromBackplaneAsync(ClusterEnvelope env, CancellationToken ct)
    {
        switch (env.Kind)
        {
            case ClusterEnvelopeKind.TopicBroadcast:
                if (env.JsonPayload is null) return;
                var chatBytes = Encoding.UTF8.GetBytes(env.JsonPayload);
                foreach (var sub in _registry.GetTopicSubscribers(env.TargetKey))
                {
                    await sub.EnqueueFrameAsync(FrameChannelType.ControlAndChat, chatBytes, ct);
                }
                break;

            case ClusterEnvelopeKind.UserAllDevicesPush:
                if (env.JsonPayload is null) return;
                var userBytes = Encoding.UTF8.GetBytes(env.JsonPayload);
                foreach (var dev in _registry.GetUserConnections(env.TargetKey))
                {
                    await dev.EnqueueFrameAsync(FrameChannelType.ControlAndChat, userBytes, ct);
                }
                break;

            case ClusterEnvelopeKind.TargetDeviceDirect:
                if (env.JsonPayload is null) return;
                var directBytes = Encoding.UTF8.GetBytes(env.JsonPayload);
                if (!string.IsNullOrEmpty(env.SubTargetDeviceId))
                {
                    var targetDev = _registry.GetDeviceConnection(env.TargetKey, env.SubTargetDeviceId);
                    if (targetDev is not null)
                        await targetDev.EnqueueFrameAsync(FrameChannelType.ControlAndChat, directBytes, ct);
                }
                else
                {
                    foreach (var dev in _registry.GetUserConnections(env.TargetKey))
                        await dev.EnqueueFrameAsync(FrameChannelType.ControlAndChat, directBytes, ct);
                }
                break;

            case ClusterEnvelopeKind.SmallBinaryRelay:
                if (env.BinaryPayload is null) return;
                foreach (var sub in _registry.GetTopicSubscribers(env.TargetKey))
                {
                    await sub.EnqueueFrameAsync(FrameChannelType.FastBinaryRelay, env.BinaryPayload, ct);
                }
                break;

            case ClusterEnvelopeKind.WebRtcSignal:
                if (env.JsonPayload is null) return;
                var sigBytes = Encoding.UTF8.GetBytes(env.JsonPayload);
                if (!string.IsNullOrEmpty(env.SubTargetDeviceId))
                {
                    var targetDev = _registry.GetDeviceConnection(env.TargetKey, env.SubTargetDeviceId);
                    if (targetDev is not null)
                        await targetDev.EnqueueFrameAsync(FrameChannelType.WebRtcSignaling, sigBytes, ct);
                }
                else
                {
                    foreach (var dev in _registry.GetUserConnections(env.TargetKey))
                        await dev.EnqueueFrameAsync(FrameChannelType.WebRtcSignaling, sigBytes, ct);
                }
                break;

            case ClusterEnvelopeKind.TopicWebRtcBroadcast:
                if (env.JsonPayload is null) return;
                var roomSigBytes = Encoding.UTF8.GetBytes(env.JsonPayload);
                foreach (var sub in _registry.GetTopicSubscribers(env.TargetKey))
                {
                    await sub.EnqueueFrameAsync(FrameChannelType.WebRtcSignaling, roomSigBytes, ct);
                }
                break;
        }
    }
}
