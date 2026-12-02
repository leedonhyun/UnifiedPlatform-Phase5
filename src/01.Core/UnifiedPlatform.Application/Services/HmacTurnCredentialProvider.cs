using System.Security.Cryptography;
using System.Text;
using UnifiedPlatform.Application.Abstractions;

namespace UnifiedPlatform.Application.Services;

public sealed record TurnServerOptions(
    IReadOnlyList<string> StunUrls,
    IReadOnlyList<string> TurnUrls,
    string SharedSecret,
    int DefaultTtlSeconds = 3600
);

/// <summary>
/// Coturn(RFC 5769 / Coturn REST API) 호환 HMAC-SHA1 단기 TURN 자격 증명 발급기
/// </summary>
public sealed class HmacTurnCredentialProvider : ITurnCredentialProvider
{
    private readonly TurnServerOptions _options;

    public HmacTurnCredentialProvider(TurnServerOptions options)
    {
        _options = options;
    }

    public IceServersResponse IssueCredentials(string userId, TimeSpan? ttl = null)
    {
        var effectiveTtl = (int)(ttl?.TotalSeconds ?? _options.DefaultTtlSeconds);
        if (effectiveTtl < 60) effectiveTtl = 60;

        var now = DateTimeOffset.UtcNow;
        var expiresAt = now.AddSeconds(effectiveTtl);
        var unixExpiry = expiresAt.ToUnixTimeSeconds();

        var sanitizedUser = string.IsNullOrWhiteSpace(userId)
            ? "anonymous"
            : userId.Replace(":", "_");

        var username = $"{unixExpiry}:{sanitizedUser}";
        var hmacBytes = HMACSHA1.HashData(
            Encoding.UTF8.GetBytes(_options.SharedSecret),
            Encoding.UTF8.GetBytes(username));
        var password = Convert.ToBase64String(hmacBytes);

        var servers = new List<IceServerConfig>();
        if (_options.StunUrls.Count > 0)
        {
            servers.Add(new IceServerConfig(_options.StunUrls));
        }
        if (_options.TurnUrls.Count > 0)
        {
            servers.Add(new IceServerConfig(_options.TurnUrls, username, password));
        }

        return new IceServersResponse(
            Username: username,
            Password: password,
            TtlSeconds: effectiveTtl,
            ExpiresAt: expiresAt,
            IceServers: servers);
    }
}
