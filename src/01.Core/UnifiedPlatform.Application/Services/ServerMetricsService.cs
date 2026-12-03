using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Hosting;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Contracts;
using UnifiedPlatform.Domain.Enums;

namespace UnifiedPlatform.Application.Services;

/// <summary>
/// 100,000+ 동시 접속 부하 테스트 환경에서도 성능 간섭 없이
/// Interlocked 카운터와 1초 주기 스냅샷만으로 실시간 운영 지표를 집계하는 서비스
/// </summary>
public sealed class ServerMetricsService : BackgroundService, IServerMetricsCollector
{
    private const int MaxHistorySamples = 90;

    private readonly IConnectionRegistry _registry;
    private readonly IPersistenceQueueMetrics? _queueMetrics;
    private readonly string _nodeId;
    private readonly int _port;
    private readonly string _persistenceProvider;
    private readonly string _backplaneProvider;
    private readonly string _storageProvider;
    private readonly DateTimeOffset _startedAt = DateTimeOffset.UtcNow;

    private long _totalConnectedEver;
    private long _totalDisconnectedEver;
    private int _peakConnections;

    private long _totalInboundFrames;
    private long _totalInboundBytes;
    private long _totalOutboundFrames;
    private long _totalOutboundBytes;

    private long _totalChatPersisted;
    private long _totalPersistLatencyTicks;
    private long _totalBackplanePublished;
    private long _totalBackplaneReceived;
    private long _totalErrors;

    private readonly ConcurrentQueue<DashboardSamplePoint> _history = new();
    private volatile DashboardSnapshotResponse _latestSnapshot;

    public ServerMetricsService(
        IConnectionRegistry registry,
        string nodeId,
        int port,
        string persistenceProvider,
        string backplaneProvider,
        string storageProvider,
        IPersistenceQueueMetrics? queueMetrics = null)
    {
        _registry = registry;
        _nodeId = nodeId;
        _port = port;
        _persistenceProvider = persistenceProvider;
        _backplaneProvider = backplaneProvider;
        _storageProvider = storageProvider;
        _queueMetrics = queueMetrics;

        _latestSnapshot = CreateInitialSnapshot();
    }

    public DashboardSnapshotResponse GetLatestSnapshot() => _latestSnapshot;

    public void RecordConnectionOpened()
    {
        Interlocked.Increment(ref _totalConnectedEver);
        var current = _registry.TotalLocalConnections;
        int prevPeak;
        while (current > (prevPeak = Volatile.Read(ref _peakConnections)))
        {
            if (Interlocked.CompareExchange(ref _peakConnections, current, prevPeak) == prevPeak)
                break;
        }
    }

    public void RecordConnectionClosed()
    {
        Interlocked.Increment(ref _totalDisconnectedEver);
    }

    public void RecordInboundFrame(FrameChannelType channel, int payloadBytes)
    {
        Interlocked.Increment(ref _totalInboundFrames);
        if (payloadBytes > 0)
            Interlocked.Add(ref _totalInboundBytes, payloadBytes);
    }

    public void RecordOutboundDispatch(int recipientCount, int payloadBytes)
    {
        if (recipientCount <= 0) return;
        Interlocked.Add(ref _totalOutboundFrames, recipientCount);
        if (payloadBytes > 0)
            Interlocked.Add(ref _totalOutboundBytes, (long)recipientCount * payloadBytes);
    }

    public void RecordChatMessagePersisted(double latencyMs)
    {
        Interlocked.Increment(ref _totalChatPersisted);
        var scaled = (long)(latencyMs * 100.0);
        if (scaled > 0)
            Interlocked.Add(ref _totalPersistLatencyTicks, scaled);
    }

    public void RecordBackplanePublish()
    {
        Interlocked.Increment(ref _totalBackplanePublished);
    }

    public void RecordBackplaneReceived()
    {
        Interlocked.Increment(ref _totalBackplaneReceived);
    }

    public void RecordError()
    {
        Interlocked.Increment(ref _totalErrors);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var proc = Process.GetCurrentProcess();
        var prevCpuTime = proc.TotalProcessorTime;
        var prevSampleTimestamp = Stopwatch.GetTimestamp();

        long prevInboundFrames = 0;
        long prevInboundBytes = 0;
        long prevOutboundFrames = 0;
        long prevOutboundBytes = 0;
        long prevPersistCount = 0;
        long prevPersistTicks = 0;

        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (!await timer.WaitForNextTickAsync(stoppingToken))
                    break;
            }
            catch (OperationCanceledException)
            {
                break;
            }

            var nowTimestamp = Stopwatch.GetTimestamp();
            var elapsedSec = Math.Max(0.1, (double)(nowTimestamp - prevSampleTimestamp) / Stopwatch.Frequency);
            prevSampleTimestamp = nowTimestamp;

            proc.Refresh();
            var curCpuTime = proc.TotalProcessorTime;
            var cpuUsedMs = (curCpuTime - prevCpuTime).TotalMilliseconds;
            prevCpuTime = curCpuTime;

            var cpuPercent = Math.Clamp(
                (cpuUsedMs / (elapsedSec * 1000.0 * Environment.ProcessorCount)) * 100.0,
                0.0,
                100.0);

            var curInboundFrames = Interlocked.Read(ref _totalInboundFrames);
            var curInboundBytes = Interlocked.Read(ref _totalInboundBytes);
            var curOutboundFrames = Interlocked.Read(ref _totalOutboundFrames);
            var curOutboundBytes = Interlocked.Read(ref _totalOutboundBytes);
            var curPersistCount = Interlocked.Read(ref _totalChatPersisted);
            var curPersistTicks = Interlocked.Read(ref _totalPersistLatencyTicks);

            var inboundMsgsPerSec = (curInboundFrames - prevInboundFrames) / elapsedSec;
            var outboundFramesPerSec = (curOutboundFrames - prevOutboundFrames) / elapsedSec;
            var inboundMbps = ((curInboundBytes - prevInboundBytes) * 8.0 / 1_000_000.0) / elapsedSec;
            var outboundMbps = ((curOutboundBytes - prevOutboundBytes) * 8.0 / 1_000_000.0) / elapsedSec;

            var deltaPersistCount = curPersistCount - prevPersistCount;
            var deltaPersistTicks = curPersistTicks - prevPersistTicks;
            var persistAvgMs = deltaPersistCount > 0
                ? (deltaPersistTicks / 100.0) / deltaPersistCount
                : 0.0;

            prevInboundFrames = curInboundFrames;
            prevInboundBytes = curInboundBytes;
            prevOutboundFrames = curOutboundFrames;
            prevOutboundBytes = curOutboundBytes;
            prevPersistCount = curPersistCount;
            prevPersistTicks = curPersistTicks;

            var activeConn = _registry.TotalLocalConnections;
            var activeRooms = _registry.TotalActiveRooms;
            var totalSubs = _registry.TotalTopicSubscriptions;
            var pendingQueue = _queueMetrics?.PendingWriteQueueCount ?? 0;
            var workingSetMb = proc.WorkingSet64 / (1024.0 * 1024.0);
            var managedHeapMb = GC.GetTotalMemory(false) / (1024.0 * 1024.0);

            ThreadPool.GetAvailableThreads(out var availWorker, out var availIo);
            ThreadPool.GetMaxThreads(out var maxWorker, out var maxIo);
            var activeWorker = Math.Max(0, maxWorker - availWorker);
            var activeIo = Math.Max(0, maxIo - availIo);

            var nowUtc = DateTimeOffset.UtcNow;
            var point = new DashboardSamplePoint(
                UnixMs: nowUtc.ToUnixTimeMilliseconds(),
                ActiveConnections: activeConn,
                ActiveRooms: activeRooms,
                InboundMsgsPerSec: Math.Round(inboundMsgsPerSec, 1),
                OutboundFramesPerSec: Math.Round(outboundFramesPerSec, 1),
                PersistAvgMs: Math.Round(persistAvgMs, 2),
                PendingWriteQueue: pendingQueue,
                CpuPercent: Math.Round(cpuPercent, 1),
                WorkingSetMb: Math.Round(workingSetMb, 1));

            _history.Enqueue(point);
            while (_history.Count > MaxHistorySamples)
            {
                _history.TryDequeue(out _);
            }

            _latestSnapshot = new DashboardSnapshotResponse(
                NodeId: _nodeId,
                Port: _port,
                Runtime: $".NET {Environment.Version}",
                PersistenceProvider: _persistenceProvider,
                BackplaneProvider: _backplaneProvider,
                StorageProvider: _storageProvider,
                StartedAt: _startedAt,
                UptimeSeconds: (long)(nowUtc - _startedAt).TotalSeconds,
                ActiveConnections: activeConn,
                PeakConnections: Volatile.Read(ref _peakConnections),
                ActiveRooms: activeRooms,
                TotalSubscriptions: totalSubs,
                TotalConnectedEver: Interlocked.Read(ref _totalConnectedEver),
                TotalDisconnectedEver: Interlocked.Read(ref _totalDisconnectedEver),
                TotalInboundFrames: curInboundFrames,
                TotalInboundBytes: curInboundBytes,
                TotalOutboundFrames: curOutboundFrames,
                TotalOutboundBytes: curOutboundBytes,
                TotalChatPersisted: curPersistCount,
                PendingWriteQueue: pendingQueue,
                TotalBackplanePublished: Interlocked.Read(ref _totalBackplanePublished),
                TotalBackplaneReceived: Interlocked.Read(ref _totalBackplaneReceived),
                TotalErrors: Interlocked.Read(ref _totalErrors),
                InboundMsgsPerSec: Math.Round(inboundMsgsPerSec, 1),
                OutboundFramesPerSec: Math.Round(outboundFramesPerSec, 1),
                InboundMbps: Math.Round(inboundMbps, 2),
                OutboundMbps: Math.Round(outboundMbps, 2),
                PersistAvgMs: Math.Round(persistAvgMs, 2),
                CpuPercent: Math.Round(cpuPercent, 1),
                WorkingSetMb: Math.Round(workingSetMb, 1),
                ManagedHeapMb: Math.Round(managedHeapMb, 1),
                Gen0Collections: GC.CollectionCount(0),
                Gen1Collections: GC.CollectionCount(1),
                Gen2Collections: GC.CollectionCount(2),
                ThreadPoolWorkerThreads: activeWorker,
                ThreadPoolCompletionPortThreads: activeIo,
                History: _history.ToArray());
        }
    }

    private DashboardSnapshotResponse CreateInitialSnapshot() => new(
        NodeId: _nodeId,
        Port: _port,
        Runtime: $".NET {Environment.Version}",
        PersistenceProvider: _persistenceProvider,
        BackplaneProvider: _backplaneProvider,
        StorageProvider: _storageProvider,
        StartedAt: _startedAt,
        UptimeSeconds: 0,
        ActiveConnections: 0,
        PeakConnections: 0,
        ActiveRooms: 0,
        TotalSubscriptions: 0,
        TotalConnectedEver: 0,
        TotalDisconnectedEver: 0,
        TotalInboundFrames: 0,
        TotalInboundBytes: 0,
        TotalOutboundFrames: 0,
        TotalOutboundBytes: 0,
        TotalChatPersisted: 0,
        PendingWriteQueue: 0,
        TotalBackplanePublished: 0,
        TotalBackplaneReceived: 0,
        TotalErrors: 0,
        InboundMsgsPerSec: 0,
        OutboundFramesPerSec: 0,
        InboundMbps: 0,
        OutboundMbps: 0,
        PersistAvgMs: 0,
        CpuPercent: 0,
        WorkingSetMb: 0,
        ManagedHeapMb: 0,
        Gen0Collections: 0,
        Gen1Collections: 0,
        Gen2Collections: 0,
        ThreadPoolWorkerThreads: 0,
        ThreadPoolCompletionPortThreads: 0,
        History: Array.Empty<DashboardSamplePoint>());
}
