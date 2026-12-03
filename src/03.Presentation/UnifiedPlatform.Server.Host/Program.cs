using System.Text.Json;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Application.Contracts;
using UnifiedPlatform.Application.Services;
using UnifiedPlatform.Backplane.InMemory;
using UnifiedPlatform.Backplane.Nats;
using UnifiedPlatform.Backplane.Redis;
using UnifiedPlatform.Domain.Entities;
using UnifiedPlatform.Domain.Enums;
using UnifiedPlatform.Persistence.InMemory;
using UnifiedPlatform.Persistence.Postgres;
using UnifiedPlatform.Storage.Local;
using UnifiedPlatform.Storage.S3;
using UnifiedPlatform.Transport.WebSocket;

var builder = WebApplication.CreateBuilder(args);

ThreadPool.SetMinThreads(workerThreads: 500, completionPortThreads: 500);

var nodeId = builder.Configuration["NodeId"] ?? Environment.MachineName;
var port = builder.Configuration.GetValue<int?>("Port") ?? 5001;
var verboseSessionLogs = builder.Configuration.GetValue("Logging:VerboseSessionLogs", false);

var certPath = builder.Configuration["Kestrel:CertificatePath"] ?? @"D:\local.moleee.com.pfx";
var certPassword = builder.Configuration["Kestrel:CertificatePassword"] ?? "12345";
var useHttps = builder.Configuration.GetValue("Kestrel:UseHttps", true);

builder.WebHost.ConfigureKestrel(options =>
{
    options.Limits.MaxConcurrentConnections = 150_000;
    options.Limits.MaxRequestBodySize = null;
    options.ListenAnyIP(port, listenOptions =>
    {
        listenOptions.Protocols = HttpProtocols.Http1AndHttp2;
        if (useHttps && !string.IsNullOrWhiteSpace(certPath) && File.Exists(certPath))
        {
            listenOptions.UseHttps(certPath, certPassword);
        }
    });
});

// 1. Persistence Provider 선택 (InMemory | Postgres)
var persistenceProvider = builder.Configuration["Persistence:Provider"] ?? "InMemory";
if (persistenceProvider.Equals("Postgres", StringComparison.OrdinalIgnoreCase))
{
    var pgConn = builder.Configuration["Persistence:PostgresConnectionString"]
        ?? throw new InvalidOperationException("Persistence:PostgresConnectionString 설정이 필요합니다.");

    builder.Services.AddSingleton(sp =>
        new PostgresEventLogStore(pgConn, sp.GetRequiredService<ILogger<PostgresEventLogStore>>()));
    builder.Services.AddSingleton<IEventLogStore>(sp => sp.GetRequiredService<PostgresEventLogStore>());
    builder.Services.AddSingleton<IOffsetCommitStore>(sp => sp.GetRequiredService<PostgresEventLogStore>());
    builder.Services.AddSingleton<IReadReceiptStore>(sp => sp.GetRequiredService<PostgresEventLogStore>());
    builder.Services.AddSingleton<IUploadSessionStore>(sp => sp.GetRequiredService<PostgresEventLogStore>());
    builder.Services.AddSingleton<IPersistenceQueueMetrics>(sp => sp.GetRequiredService<PostgresEventLogStore>());
    builder.Services.AddHostedService(sp => sp.GetRequiredService<PostgresEventLogStore>());

    builder.Services.AddSingleton(sp =>
        new PostgresConnectionRegistry(pgConn, nodeId, sp.GetRequiredService<ILogger<PostgresConnectionRegistry>>()));
    builder.Services.AddSingleton<IConnectionRegistry>(sp => sp.GetRequiredService<PostgresConnectionRegistry>());
    builder.Services.AddHostedService(sp => sp.GetRequiredService<PostgresConnectionRegistry>());

    builder.Services.AddSingleton(sp =>
        new PostgresWebRtcCallSessionStore(pgConn, sp.GetRequiredService<ILogger<PostgresWebRtcCallSessionStore>>()));
    builder.Services.AddSingleton<IWebRtcCallSessionStore>(sp => sp.GetRequiredService<PostgresWebRtcCallSessionStore>());
}
else
{
    builder.Services.AddSingleton<IConnectionRegistry, InMemoryConnectionRegistry>();
    builder.Services.AddSingleton<IEventLogStore, InMemoryEventLogStore>();
    builder.Services.AddSingleton<IOffsetCommitStore, InMemoryOffsetCommitStore>();
    builder.Services.AddSingleton<IReadReceiptStore, InMemoryReadReceiptStore>();
    builder.Services.AddSingleton<IUploadSessionStore, InMemoryUploadSessionStore>();
    builder.Services.AddSingleton<IWebRtcCallSessionStore, InMemoryWebRtcCallSessionStore>();
}

// 2. Cluster Backplane Provider 선택 (InMemory | Nats | Redis)
var backplaneProvider = builder.Configuration["Backplane:Provider"] ?? "InMemory";
if (backplaneProvider.Equals("Nats", StringComparison.OrdinalIgnoreCase))
{
    var natsUrl = builder.Configuration["Backplane:NatsUrl"] ?? "nats://localhost:4222";
    builder.Services.AddSingleton<IClusterBackplane>(sp =>
        new NatsClusterBackplane(natsUrl, sp.GetRequiredService<ILogger<NatsClusterBackplane>>()));
}
else if (backplaneProvider.Equals("Redis", StringComparison.OrdinalIgnoreCase))
{
    var redisConn = builder.Configuration["Backplane:RedisConnectionString"] ?? "localhost:6379";
    builder.Services.AddSingleton<IClusterBackplane>(sp =>
        new RedisClusterBackplane(redisConn, sp.GetRequiredService<ILogger<RedisClusterBackplane>>()));
}
else
{
    builder.Services.AddSingleton<IClusterBackplane, LocalLoopbackBackplane>();
}

// 3. File Storage Provider 선택 (Local | S3) [Phase 3]
var storageProvider = builder.Configuration["Storage:Provider"] ?? "Local";
if (storageProvider.Equals("S3", StringComparison.OrdinalIgnoreCase))
{
    var s3Opts = new S3StorageOptions(
        Endpoint: builder.Configuration["Storage:S3:Endpoint"] ?? "http://localhost:9000",
        BucketName: builder.Configuration["Storage:S3:BucketName"] ?? "urdep-files",
        AccessKey: builder.Configuration["Storage:S3:AccessKey"] ?? "minioadmin",
        SecretKey: builder.Configuration["Storage:S3:SecretKey"] ?? "minioadmin",
        Region: builder.Configuration["Storage:S3:Region"] ?? "us-east-1",
        ForcePathStyle: builder.Configuration.GetValue("Storage:S3:ForcePathStyle", true));

    builder.Services.AddSingleton<IFileStorageProvider>(new S3CompatibleFileStorageProvider(s3Opts));
}
else
{
    var configuredUploadPath = builder.Configuration["Storage:UploadPath"] ?? "uploads";
    var uploadRoot = Path.IsPathRooted(configuredUploadPath)
        ? configuredUploadPath
        : Path.Combine(builder.Environment.ContentRootPath, configuredUploadPath);
    builder.Services.AddSingleton<IFileStorageProvider>(new LocalDiskFileStorageProvider(uploadRoot));
}

// 4. WebRTC STUN/TURN & Call Session Services [Phase 4]
var stunUrls = builder.Configuration.GetSection("WebRtc:StunUrls").Get<string[]>() ?? ["stun:stun.l.google.com:19302"];
var turnUrls = builder.Configuration.GetSection("WebRtc:TurnUrls").Get<string[]>() ?? [];
var turnSecret = builder.Configuration["WebRtc:TurnSharedSecret"] ?? "urdep-coturn-shared-secret-change-in-prod";
var turnTtl = builder.Configuration.GetValue("WebRtc:CredentialTtlSeconds", 3600);

builder.Services.AddSingleton<ITurnCredentialProvider>(
    new HmacTurnCredentialProvider(new TurnServerOptions(stunUrls, turnUrls, turnSecret, turnTtl)));

// 5. Core Services & Real-Time Operations Dashboard DI 조립
builder.Services.AddSingleton(sp => new ServerMetricsService(
    sp.GetRequiredService<IConnectionRegistry>(),
    nodeId,
    port,
    persistenceProvider,
    backplaneProvider,
    storageProvider,
    sp.GetService<IPersistenceQueueMetrics>()));
builder.Services.AddSingleton<IServerMetricsCollector>(sp => sp.GetRequiredService<ServerMetricsService>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<ServerMetricsService>());

builder.Services.AddSingleton(sp => new UnifiedMessageRouter(
    sp.GetRequiredService<IConnectionRegistry>(),
    sp.GetRequiredService<IClusterBackplane>(),
    sp.GetRequiredService<IEventLogStore>(),
    nodeId,
    sp.GetService<IOffsetCommitStore>(),
    sp.GetService<IWebRtcCallSessionStore>(),
    sp.GetService<IServerMetricsCollector>(),
    sp.GetService<IReadReceiptStore>()));

builder.Services.AddSingleton(sp => new ResumableUploadService(
    sp.GetRequiredService<IFileStorageProvider>(),
    sp.GetRequiredService<IUploadSessionStore>(),
    sp.GetRequiredService<IEventLogStore>(),
    sp.GetRequiredService<IClusterBackplane>(),
    nodeId));

builder.Services.AddCors(o => o.AddDefaultPolicy(p => p.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod()));

var app = builder.Build();

// Postgres 스키마 자동 초기화
if (app.Services.GetService<PostgresEventLogStore>() is { } pgStore)
{
    await pgStore.InitializeSchemaAsync();
}
if (app.Services.GetService<PostgresConnectionRegistry>() is { } pgReg)
{
    await pgReg.InitializeSchemaAsync();
}
if (app.Services.GetService<PostgresWebRtcCallSessionStore>() is { } pgCallStore)
{
    await pgCallStore.InitializeSchemaAsync();
}

app.UseCors();
app.UseDefaultFiles();
app.UseStaticFiles();
app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = TimeSpan.FromSeconds(20) });

// 1. 다중 디바이스 통합 WebSocket 엔드포인트
app.Map("/ws/unified", async (
    HttpContext context,
    IConnectionRegistry registry,
    UnifiedMessageRouter router,
    IServerMetricsCollector metrics) =>
{
    if (!context.WebSockets.IsWebSocketRequest)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        return;
    }

    var userId = context.Request.Query["userId"].ToString();
    if (string.IsNullOrWhiteSpace(userId)) userId = "user-default";

    var deviceId = context.Request.Query["deviceId"].ToString();
    if (string.IsNullOrWhiteSpace(deviceId)) deviceId = Guid.NewGuid().ToString("N")[..8];

    var deviceName = context.Request.Query["deviceName"].ToString();
    if (string.IsNullOrWhiteSpace(deviceName)) deviceName = "WebBrowser";

    var platformStr = context.Request.Query["platform"].ToString();
    _ = Enum.TryParse<DevicePlatform>(platformStr, true, out var platform);

    using var webSocket = await context.WebSockets.AcceptWebSocketAsync();
    var session = new DeviceSession(
        ConnectionId: Guid.NewGuid(),
        UserId: userId,
        DeviceId: deviceId,
        DeviceName: deviceName,
        Platform: platform,
        NodeId: nodeId,
        ConnectedAt: DateTimeOffset.UtcNow);

    metrics.RecordConnectionOpened();
    if (verboseSessionLogs)
        Console.WriteLine($"[Connected] Node={nodeId} | User={userId} | Device={deviceName}({deviceId})");

    try
    {
        var connection = new WebSocketDeviceConnection(webSocket, session);
        await connection.RunSessionLoopAsync(registry, router, context.RequestAborted);
    }
    finally
    {
        metrics.RecordConnectionClosed();
        if (verboseSessionLogs)
            Console.WriteLine($"[Disconnected] Node={nodeId} | User={userId} | Device={deviceName}({deviceId})");
    }
});

// 2. [Phase 3] 대용량 파일 청크 이어올리기(Resumable Upload + SHA-256 무결성 검증) 엔드포인트
app.MapPost("/api/files/resumable/init", async (
    HttpRequest request,
    ResumableUploadService uploadService,
    CancellationToken ct) =>
{
    var req = await JsonSerializer.DeserializeAsync(
        request.Body,
        PlatformJsonContext.Default.InitResumableUploadRequest,
        ct);

    if (req is null || string.IsNullOrWhiteSpace(req.RoomId) || string.IsNullOrWhiteSpace(req.FileName) || req.TotalSize <= 0)
        return Results.BadRequest("roomId, fileName, totalSize(1 이상)가 필요합니다.");

    var status = await uploadService.InitiateAsync(req, ct);
    return Results.Json(status, PlatformJsonContext.Default.ResumableUploadStatusResponse);
});

app.MapGet("/api/files/resumable/{uploadId}", async (
    string uploadId,
    ResumableUploadService uploadService,
    CancellationToken ct) =>
{
    var status = await uploadService.GetStatusAsync(uploadId, ct);
    return status is null
        ? Results.NotFound()
        : Results.Json(status, PlatformJsonContext.Default.ResumableUploadStatusResponse);
});

app.MapPatch("/api/files/resumable/{uploadId}/chunk", async (
    string uploadId,
    HttpRequest request,
    ResumableUploadService uploadService,
    CancellationToken ct) =>
{
    if (!long.TryParse(request.Headers["Upload-Offset"].FirstOrDefault(), out var offset))
        return Results.BadRequest("Upload-Offset 헤더가 필요합니다.");

    var chunkSha256 = request.Headers["X-Chunk-Sha256"].FirstOrDefault();
    var contentLength = request.ContentLength ?? 0L;

    try
    {
        var status = await uploadService.UploadChunkAsync(uploadId, offset, request.Body, contentLength, chunkSha256, ct);
        return Results.Json(status, PlatformJsonContext.Default.ResumableUploadStatusResponse);
    }
    catch (KeyNotFoundException)
    {
        return Results.NotFound();
    }
    catch (InvalidDataException ex)
    {
        return Results.UnprocessableEntity(new { error = ex.Message });
    }
    catch (InvalidOperationException ex)
    {
        return Results.Conflict(new { error = ex.Message });
    }
});

app.MapPost("/api/files/resumable/{uploadId}/state", async (
    string uploadId,
    HttpRequest request,
    ResumableUploadService uploadService,
    CancellationToken ct) =>
{
    var state = request.Query["state"].ToString();
    if (string.IsNullOrWhiteSpace(state)) state = "PAUSED";
    await uploadService.NotifyUploadStateAsync(uploadId, state.ToUpperInvariant(), ct);
    return Results.Ok(new { uploadId, state = state.ToUpperInvariant() });
});

// 3. [Phase 3] 스토리지 추상화 기반 Range 이어받기 다운로드
app.MapGet("/api/files/download/{uploadId}", async (
    string uploadId,
    ResumableUploadService uploadService,
    CancellationToken ct) =>
{
    var found = await uploadService.OpenDownloadAsync(uploadId, ct);
    if (found is null) return Results.NotFound();

    var (session, file) = found.Value;
    return Results.File(
        file.Stream,
        session.ContentType,
        session.OriginalFileName,
        lastModified: file.LastModified,
        enableRangeProcessing: true);
});

// 4. [Phase 4] WebRTC STUN/TURN 단기 자격 증명 발급 & 통화 세션 조회 엔드포인트
app.MapGet("/api/webrtc/ice-servers", (string? userId, int? ttlSeconds, ITurnCredentialProvider turnProvider) =>
{
    var ttl = ttlSeconds is > 0 ? TimeSpan.FromSeconds(ttlSeconds.Value) : (TimeSpan?)null;
    var creds = turnProvider.IssueCredentials(userId ?? "anonymous", ttl);
    return Results.Json(creds, PlatformJsonContext.Default.IceServersResponse);
});

app.MapGet("/api/webrtc/calls/{roomId}", async (string roomId, IWebRtcCallSessionStore callStore, CancellationToken ct) =>
{
    var sessions = await callStore.GetByRoomAsync(roomId, ct);
    return Results.Ok(sessions);
});

// 5. 실시간 서버 상태 모니터링 대시보드 API & 단축 경로
app.MapGet("/api/ops/dashboard", (ServerMetricsService metricsService) =>
{
    var snapshot = metricsService.GetLatestSnapshot();
    return Results.Json(snapshot, PlatformJsonContext.Default.DashboardSnapshotResponse);
});

app.MapGet("/dashboard", () => Results.Redirect("/dashboard.html"));
app.MapGet("/clusterdashboard", () => Results.Redirect("/clusterdashboard.html"));

app.MapGet("/health", (IConnectionRegistry reg, IClusterBackplane bp, IFileStorageProvider storage) =>
    Results.Ok(new
    {
        status = "Healthy",
        runtime = ".NET 10",
        phase = "Phase 4",
        nodeId,
        port,
        persistence = persistenceProvider,
        backplane = bp.ProviderName,
        storage = storage.ProviderName,
        localConnections = reg.TotalLocalConnections,
        clusterConnections = reg.TotalClusterConnections,
        activeRooms = reg.TotalActiveRooms
    }));

Console.WriteLine($"==================================================");
Console.WriteLine($"[UnifiedPlatform .NET 10 - Phase 4] Node={nodeId} | Port={port}");
Console.WriteLine($"Persistence={persistenceProvider} | Backplane={backplaneProvider} | Storage={storageProvider}");
if (!backplaneProvider.Equals("InMemory", StringComparison.OrdinalIgnoreCase) &&
    storageProvider.Equals("Local", StringComparison.OrdinalIgnoreCase) &&
    !Path.IsPathRooted(builder.Configuration["Storage:UploadPath"] ?? "uploads"))
{
    Console.WriteLine("[WARNING] 다중 노드 백플레인 활성화 상태에서 상대 경로 Local 디스크 스토리지를 사용 중입니다. 공유 NAS 경로 또는 Storage:Provider=S3 설정을 권장합니다.");
}
Console.WriteLine($"Dashboard UI: /dashboard.html (API: /api/ops/dashboard)");
Console.WriteLine($"==================================================");

app.Run();
