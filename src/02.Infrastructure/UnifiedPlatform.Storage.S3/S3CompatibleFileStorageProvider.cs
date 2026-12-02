using System.Globalization;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;
using System.Xml.Linq;
using UnifiedPlatform.Application.Abstractions;
using UnifiedPlatform.Domain.Entities;

namespace UnifiedPlatform.Storage.S3;

/// <summary>
/// AWS S3 / MinIO / Garage 호환 S3 Multipart Upload & Range 스트리밍 어댑터
/// (외부 리플렉션 기반 SDK 없이 NativeAOT 100% 호환 AWS SigV4 경량 구현)
/// </summary>
public sealed class S3CompatibleFileStorageProvider : IFileStorageProvider, IDisposable
{
    private readonly S3StorageOptions _options;
    private readonly HttpClient _http;

    public string ProviderName => "S3";

    public S3CompatibleFileStorageProvider(S3StorageOptions options, HttpClient? httpClient = null)
    {
        _options = options;
        _http = httpClient ?? new HttpClient { Timeout = TimeSpan.FromMinutes(10) };
    }

    private Uri BuildObjectUri(string storageKey, string? query = null)
    {
        var baseUri = _options.Endpoint.TrimEnd('/');
        var encodedKey = string.Join("/", storageKey.Split('/').Select(Uri.EscapeDataString));
        var url = _options.ForcePathStyle
            ? $"{baseUri}/{_options.BucketName}/{encodedKey}"
            : $"{baseUri}/{encodedKey}";

        if (!string.IsNullOrEmpty(query))
            url += $"?{query}";

        return new Uri(url);
    }

    public async ValueTask<string> CreateUploadSessionAsync(
        string uploadId,
        string storageKey,
        string contentType,
        CancellationToken ct = default)
    {
        var uri = BuildObjectUri(storageKey, "uploads=");
        using var req = new HttpRequestMessage(HttpMethod.Post, uri);
        req.Content = new ByteArrayContent(Array.Empty<byte>());
        req.Content.Headers.ContentType = new MediaTypeHeaderValue(contentType);

        SignRequest(req, Array.Empty<byte>());

        using var resp = await _http.SendAsync(req, ct);
        resp.EnsureSuccessStatusCode();

        var xml = await resp.Content.ReadAsStringAsync(ct);
        var doc = XDocument.Parse(xml);
        var s3UploadId = doc.Descendants().FirstOrDefault(e => e.Name.LocalName == "UploadId")?.Value
            ?? throw new InvalidOperationException("S3 InitiateMultipartUpload 응답에서 UploadId를 찾지 못했습니다.");

        return s3UploadId;
    }

    public async ValueTask<long> AppendChunkAsync(
        FileUploadSession session,
        long offset,
        Stream chunkStream,
        long chunkLength,
        string? expectedChunkSha256 = null,
        CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(session.ProviderUploadId))
            throw new InvalidOperationException("S3 Multipart UploadId가 누락되었습니다.");

        int partNumber = (int)(offset / session.ChunkSize) + 1;

        using var ms = new MemoryStream(chunkLength > 0 ? (int)chunkLength : 65536);
        await chunkStream.CopyToAsync(ms, ct);
        var bytes = ms.ToArray();

        if (!string.IsNullOrEmpty(expectedChunkSha256))
        {
            var actualSha = ToHex(SHA256.HashData(bytes));
            if (!string.Equals(actualSha, expectedChunkSha256, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidDataException($"S3 파트 SHA-256 불일치: expected={expectedChunkSha256}, actual={actualSha}");
            }
        }

        var query = $"partNumber={partNumber}&uploadId={Uri.EscapeDataString(session.ProviderUploadId)}";
        var uri = BuildObjectUri(session.StorageKey, query);

        using var req = new HttpRequestMessage(HttpMethod.Put, uri);
        req.Content = new ByteArrayContent(bytes);
        SignRequest(req, bytes);

        using var resp = await _http.SendAsync(req, ct);
        resp.EnsureSuccessStatusCode();

        return offset + bytes.LongLength;
    }

    public async ValueTask CompleteUploadAsync(FileUploadSession session, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(session.ProviderUploadId)) return;

        var listQuery = $"uploadId={Uri.EscapeDataString(session.ProviderUploadId)}";
        var listUri = BuildObjectUri(session.StorageKey, listQuery);
        using var listReq = new HttpRequestMessage(HttpMethod.Get, listUri);
        SignRequest(listReq, Array.Empty<byte>());

        using var listResp = await _http.SendAsync(listReq, ct);
        listResp.EnsureSuccessStatusCode();
        var listXml = await listResp.Content.ReadAsStringAsync(ct);
        var listDoc = XDocument.Parse(listXml);

        var parts = listDoc.Descendants()
            .Where(e => e.Name.LocalName == "Part")
            .Select(p => new
            {
                PartNumber = int.Parse(p.Elements().First(x => x.Name.LocalName == "PartNumber").Value, CultureInfo.InvariantCulture),
                ETag = p.Elements().First(x => x.Name.LocalName == "ETag").Value
            })
            .OrderBy(p => p.PartNumber)
            .ToList();

        var sb = new StringBuilder("<CompleteMultipartUpload>");
        foreach (var p in parts)
        {
            sb.Append($"<Part><PartNumber>{p.PartNumber}</PartNumber><ETag>{p.ETag}</ETag></Part>");
        }
        sb.Append("</CompleteMultipartUpload>");

        var bodyBytes = Encoding.UTF8.GetBytes(sb.ToString());
        using var completeReq = new HttpRequestMessage(HttpMethod.Post, listUri);
        completeReq.Content = new ByteArrayContent(bodyBytes);
        completeReq.Content.Headers.ContentType = new MediaTypeHeaderValue("application/xml");
        SignRequest(completeReq, bodyBytes);

        using var completeResp = await _http.SendAsync(completeReq, ct);
        completeResp.EnsureSuccessStatusCode();
    }

    public async ValueTask<StoredFileReadResult?> OpenReadStreamAsync(string storageKey, CancellationToken ct = default)
    {
        var uri = BuildObjectUri(storageKey);
        using var req = new HttpRequestMessage(HttpMethod.Get, uri);
        SignRequest(req, Array.Empty<byte>());

        var resp = await _http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);
        if (!resp.IsSuccessStatusCode)
        {
            resp.Dispose();
            return null;
        }

        var len = resp.Content.Headers.ContentLength ?? 0L;
        var contentType = resp.Content.Headers.ContentType?.ToString() ?? "application/octet-stream";
        var lastModified = resp.Content.Headers.LastModified ?? DateTimeOffset.UtcNow;
        var stream = await resp.Content.ReadAsStreamAsync(ct);

        return new StoredFileReadResult(stream, len, contentType, lastModified);
    }

    private void SignRequest(HttpRequestMessage request, byte[] payload)
    {
        var now = DateTimeOffset.UtcNow;
        var amzDate = now.ToString("yyyyMMdd'T'HHmmss'Z'", CultureInfo.InvariantCulture);
        var dateStamp = now.ToString("yyyyMMdd", CultureInfo.InvariantCulture);
        var payloadHash = ToHex(SHA256.HashData(payload));

        var uri = request.RequestUri!;
        request.Headers.Host = uri.IsDefaultPort ? uri.Host : $"{uri.Host}:{uri.Port}";
        request.Headers.TryAddWithoutValidation("x-amz-date", amzDate);
        request.Headers.TryAddWithoutValidation("x-amz-content-sha256", payloadHash);

        var canonicalUri = uri.AbsolutePath;
        var canonicalQuery = GetCanonicalQueryString(uri.Query);
        var canonicalHeaders =
            $"host:{request.Headers.Host}\n" +
            $"x-amz-content-sha256:{payloadHash}\n" +
            $"x-amz-date:{amzDate}\n";
        const string signedHeaders = "host;x-amz-content-sha256;x-amz-date";

        var canonicalRequest =
            $"{request.Method.Method}\n" +
            $"{canonicalUri}\n" +
            $"{canonicalQuery}\n" +
            $"{canonicalHeaders}\n" +
            $"{signedHeaders}\n" +
            $"{payloadHash}";

        var credentialScope = $"{dateStamp}/{_options.Region}/s3/aws4_request";
        var stringToSign =
            $"AWS4-HMAC-SHA256\n" +
            $"{amzDate}\n" +
            $"{credentialScope}\n" +
            $"{ToHex(SHA256.HashData(Encoding.UTF8.GetBytes(canonicalRequest)))}";

        var signingKey = GetSignatureKey(_options.SecretKey, dateStamp, _options.Region, "s3");
        var signature = ToHex(HmacSha256(signingKey, stringToSign));

        var authHeader =
            $"AWS4-HMAC-SHA256 Credential={_options.AccessKey}/{credentialScope}, " +
            $"SignedHeaders={signedHeaders}, Signature={signature}";

        request.Headers.TryAddWithoutValidation("Authorization", authHeader);
    }

    private static string GetCanonicalQueryString(string rawQuery)
    {
        if (string.IsNullOrEmpty(rawQuery) || rawQuery == "?") return string.Empty;
        var q = rawQuery.TrimStart('?');
        var pairs = q.Split('&', StringSplitOptions.RemoveEmptyEntries)
            .Select(part =>
            {
                var idx = part.IndexOf('=');
                return idx >= 0
                    ? (Key: part[..idx], Val: part[(idx + 1)..])
                    : (Key: part, Val: string.Empty);
            })
            .OrderBy(p => p.Key, StringComparer.Ordinal)
            .ThenBy(p => p.Val, StringComparer.Ordinal)
            .Select(p => $"{p.Key}={p.Val}");

        return string.Join("&", pairs);
    }

    private static byte[] GetSignatureKey(string secretKey, string dateStamp, string region, string service)
    {
        var kDate = HmacSha256(Encoding.UTF8.GetBytes("AWS4" + secretKey), dateStamp);
        var kRegion = HmacSha256(kDate, region);
        var kService = HmacSha256(kRegion, service);
        return HmacSha256(kService, "aws4_request");
    }

    private static byte[] HmacSha256(byte[] key, string data)
        => HMACSHA256.HashData(key, Encoding.UTF8.GetBytes(data));

    private static string ToHex(byte[] bytes)
        => Convert.ToHexStringLower(bytes);

    public void Dispose() => _http.Dispose();
}
