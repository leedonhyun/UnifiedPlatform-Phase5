using System.Collections.Concurrent;
using UnifiedPlatform.Application.Abstractions;

namespace UnifiedPlatform.Application.Services;

/// <summary>
/// 한 명의 사용자가 PC, 노트북, 스마트폰에 동시 접속할 수 있도록
/// UserId -> { ConnectionId -> IClientConnection } 이중 구조로 관리하는 로컬 레지스트리
/// </summary>
public sealed class InMemoryConnectionRegistry : IConnectionRegistry
{
    private readonly ConcurrentDictionary<Guid, IClientConnection> _byConnectionId = new();
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<Guid, IClientConnection>> _byUserId = new();
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<Guid, byte>> _topicSubscribers = new();

    public int TotalLocalConnections => _byConnectionId.Count;

    public int TotalActiveRooms
    {
        get
        {
            int count = 0;
            foreach (var kvp in _topicSubscribers)
            {
                if (!kvp.Value.IsEmpty) count++;
            }
            return count;
        }
    }

    public long TotalTopicSubscriptions
    {
        get
        {
            long sum = 0;
            foreach (var kvp in _topicSubscribers)
            {
                sum += kvp.Value.Count;
            }
            return sum;
        }
    }

    public void RegisterConnection(IClientConnection connection)
    {
        var session = connection.Session;
        _byConnectionId[session.ConnectionId] = connection;

        var userDevices = _byUserId.GetOrAdd(session.UserId, _ => new ConcurrentDictionary<Guid, IClientConnection>());
        userDevices[session.ConnectionId] = connection;
    }

    public void UnregisterConnection(Guid connectionId)
    {
        if (_byConnectionId.TryRemove(connectionId, out var conn))
        {
            if (_byUserId.TryGetValue(conn.Session.UserId, out var userDevices))
            {
                userDevices.TryRemove(connectionId, out _);
                if (userDevices.IsEmpty)
                {
                    _byUserId.TryRemove(conn.Session.UserId, out _);
                }
            }
        }
        UnsubscribeAllTopics(connectionId);
    }

    public IReadOnlyCollection<IClientConnection> GetUserConnections(string userId)
    {
        if (_byUserId.TryGetValue(userId, out var userDevices))
        {
            return userDevices.Values.ToArray();
        }
        return Array.Empty<IClientConnection>();
    }

    public IClientConnection? GetDeviceConnection(string userId, string deviceId)
    {
        if (_byUserId.TryGetValue(userId, out var userDevices))
        {
            foreach (var conn in userDevices.Values)
            {
                if (string.Equals(conn.Session.DeviceId, deviceId, StringComparison.OrdinalIgnoreCase))
                    return conn;
            }
        }
        return null;
    }

    public void SubscribeTopic(string topic, Guid connectionId)
    {
        var subs = _topicSubscribers.GetOrAdd(topic, _ => new ConcurrentDictionary<Guid, byte>());
        subs[connectionId] = 1;
    }

    public void UnsubscribeTopic(string topic, Guid connectionId)
    {
        if (_topicSubscribers.TryGetValue(topic, out var subs))
        {
            subs.TryRemove(connectionId, out _);
            if (subs.IsEmpty)
            {
                _topicSubscribers.TryRemove(topic, out _);
            }
        }
    }

    public void UnsubscribeAllTopics(Guid connectionId)
    {
        foreach (var kvp in _topicSubscribers)
        {
            if (kvp.Value.TryRemove(connectionId, out _) && kvp.Value.IsEmpty)
            {
                _topicSubscribers.TryRemove(kvp.Key, out _);
            }
        }
    }

    public IReadOnlyCollection<IClientConnection> GetTopicSubscribers(string topic)
    {
        if (!_topicSubscribers.TryGetValue(topic, out var subs) || subs.IsEmpty)
            return Array.Empty<IClientConnection>();

        var list = new List<IClientConnection>(subs.Count);
        foreach (var connId in subs.Keys)
        {
            if (_byConnectionId.TryGetValue(connId, out var conn) && conn.IsOpen)
            {
                list.Add(conn);
            }
        }
        return list;
    }
}
