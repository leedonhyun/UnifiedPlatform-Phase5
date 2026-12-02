using System.Buffers;
using System.Net.WebSockets;
using System.Threading.Channels;
using Nerdbank.Streams;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Services;
using UnifiedPlatform.Domain.Entities;
using UnifiedPlatform.Domain.Enums;

namespace UnifiedPlatform.Transport.WebSocket;

/// <summary>
/// WebSocket + Nerdbank.Streams(Sequence<byte>) 기반 단일 디바이스 연결 어댑터
/// </summary>
public sealed class WebSocketDeviceConnection : IClientConnection
{
    private readonly System.Net.WebSockets.WebSocket _socket;
    private readonly Channel<ReadOnlyMemory<byte>> _outboundQueue;

    public DeviceSession Session { get; }
    public bool IsOpen => _socket.State == WebSocketState.Open;

    public WebSocketDeviceConnection(System.Net.WebSockets.WebSocket socket, DeviceSession session)
    {
        _socket = socket;
        Session = session;
        _outboundQueue = Channel.CreateBounded<ReadOnlyMemory<byte>>(new BoundedChannelOptions(512)
        {
            FullMode = BoundedChannelFullMode.DropOldest
        });
    }

    public ValueTask EnqueueFrameAsync(FrameChannelType channel, ReadOnlyMemory<byte> payload, CancellationToken ct = default)
    {
        if (!IsOpen) return ValueTask.CompletedTask;

        var framed = new byte[1 + payload.Length];
        framed[0] = (byte)channel;
        payload.Span.CopyTo(framed.AsSpan(1));

        _outboundQueue.Writer.TryWrite(framed);
        return ValueTask.CompletedTask;
    }

    public async Task RunSessionLoopAsync(
        IConnectionRegistry registry,
        UnifiedMessageRouter router,
        CancellationToken ct)
    {
        registry.RegisterConnection(this);
        await router.PushActiveDevicesToUserAsync(Session.UserId, ct);

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var token = linkedCts.Token;

        try
        {
            var sendTask = Task.Run(async () =>
            {
                await foreach (var frame in _outboundQueue.Reader.ReadAllAsync(token))
                {
                    if (_socket.State != WebSocketState.Open) break;
                    await _socket.SendAsync(frame, WebSocketMessageType.Binary, endOfMessage: true, token);
                }
            }, token);

            var recvTask = Task.Run(async () =>
            {
                // Nerdbank.Streams Sequence<byte>로 ArrayPool 기반 청크 조립 (LOH 할당 방지)
                using var seq = new Sequence<byte>(ArrayPool<byte>.Shared);

                while (!token.IsCancellationRequested && _socket.State == WebSocketState.Open)
                {
                    var mem = seq.GetMemory(8192);
                    var result = await _socket.ReceiveAsync(mem, token);

                    if (result.MessageType == WebSocketMessageType.Close)
                        break;

                    seq.Advance(result.Count);

                    if (result.EndOfMessage)
                    {
                        var fullSeq = seq.AsReadOnlySequence;
                        if (!fullSeq.IsEmpty)
                        {
                            var channel = (FrameChannelType)fullSeq.FirstSpan[0];
                            await router.RouteInboundFrameAsync(this, channel, fullSeq.Slice(1), token);
                        }
                        seq.Reset();
                    }
                }
            }, token);

            await Task.WhenAny(sendTask, recvTask);
        }
        catch (OperationCanceledException) { }
        catch (WebSocketException) { }
        finally
        {
            linkedCts.Cancel();
            registry.UnregisterConnection(Session.ConnectionId);
            await router.PushActiveDevicesToUserAsync(Session.UserId, CancellationToken.None);
            await DisposeAsync();
        }
    }

    public async ValueTask DisposeAsync()
    {
        _outboundQueue.Writer.TryComplete();
        if (_socket.State is WebSocketState.Open or WebSocketState.CloseReceived)
        {
            try
            {
                await _socket.CloseAsync(WebSocketCloseStatus.NormalClosure, "Session Closed", CancellationToken.None);
            }
            catch { }
        }
        _socket.Dispose();
    }
}
