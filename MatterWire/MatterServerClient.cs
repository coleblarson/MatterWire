using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace MatterWire;

/// <summary>
/// One WebSocket to a matterjs-server (or the python-matter-server it replaced; same API). Call <see cref="ConnectAsync"/>,
/// which completes once the server's unsolicited <c>server_info</c> frame has arrived, then <see cref="StartListeningAsync"/>
/// to receive every node and subscribe this connection to events; from then on <see cref="Nodes"/> is kept current and the
/// typed events fire. Commands are correlated by <c>message_id</c>, so any number may be in flight. Thread-safe; events are
/// raised on the receive loop's thread, so a UI marshals them itself.
/// </summary>
public sealed class MatterServerClient : IAsyncDisposable
{
    private static readonly JsonSerializerOptions Json = new()
    {
        PropertyNameCaseInsensitive = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        NumberHandling = JsonNumberHandling.AllowReadingFromString,
    };

    private readonly IMatterTransport _transport;
    private readonly ConcurrentDictionary<string, TaskCompletionSource<JsonElement>> _pending = new();
    private readonly ConcurrentDictionary<long, MatterNode> _nodes = new();
    private readonly CancellationTokenSource _lifetime = new();
    private TaskCompletionSource<ServerInfo> _serverInfoArrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task? _receiveLoop;
    private long _nextMessageId;
    private bool _disposed;

    public MatterServerClient(Uri url, IMatterTransport? transport = null)
    {
        Url = url;
        _transport = transport ?? new ClientWebSocketTransport();
    }

    public Uri Url { get; }

    /// <summary>What the server said about itself on connect; null until <see cref="ConnectAsync"/> completes.</summary>
    public ServerInfo? ServerInfo { get; private set; }

    public bool IsConnected { get; private set; }

    /// <summary>
    /// The longest any one command may wait for its reply before failing with <see cref="TimeoutException"/>. A safety net,
    /// not a tuning knob: the server answers most commands in milliseconds and commissioning within its own 3-minute
    /// discovery window, so the default is generous. Without it, a frame the client could not parse (see
    /// <c>client_parse_error</c> on <see cref="EventReceived"/>) would leave the caller awaiting forever.
    /// </summary>
    public TimeSpan CommandTimeout { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Every node the server reported, by id, kept current after <see cref="StartListeningAsync"/>.</summary>
    public IReadOnlyDictionary<long, MatterNode> Nodes => _nodes;

    public event EventHandler<AttributeUpdatedEventArgs>? AttributeUpdated;
    public event EventHandler<MatterNode>? NodeAdded;
    public event EventHandler<MatterNode>? NodeUpdated;
    public event EventHandler<long>? NodeRemoved;
    /// <summary>Every event frame, including the typed ones above, for anything without a typed surface.</summary>
    public event EventHandler<MatterEventArgs>? EventReceived;
    /// <summary>The socket closed, cleanly or not. Pending commands have already been failed.</summary>
    public event EventHandler<Exception?>? Disconnected;

    /// <summary>Opens the socket and waits for <c>server_info</c>.</summary>
    public async Task<ServerInfo> ConnectAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (IsConnected)
            return ServerInfo!;

        _serverInfoArrived = new TaskCompletionSource<ServerInfo>(TaskCreationOptions.RunContinuationsAsynchronously);
        await _transport.ConnectAsync(Url, ct).ConfigureAwait(false);
        IsConnected = true;
        _receiveLoop = Task.Run(() => ReceiveLoopAsync(_lifetime.Token), CancellationToken.None);

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, _lifetime.Token);
        linked.CancelAfter(TimeSpan.FromSeconds(15));
        try
        {
            return await _serverInfoArrived.Task.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new MatterServerDisconnectedException($"No server_info from {Url} within 15 s: is that a matterjs-server endpoint?");
        }
    }

    // ----- commands -----

    public Task<IReadOnlyList<MatterNode>> StartListeningAsync(CancellationToken ct = default) =>
        NodesFromAsync("start_listening", null, ct);

    public Task<IReadOnlyList<MatterNode>> GetNodesAsync(bool onlyAvailable = false, CancellationToken ct = default) =>
        NodesFromAsync("get_nodes", new { only_available = onlyAvailable }, ct);

    public async Task<MatterNode> GetNodeAsync(long nodeId, CancellationToken ct = default) =>
        Remember(Deserialize<MatterNode>(await SendAsync("get_node", new { node_id = nodeId }, ct).ConfigureAwait(false), "get_node"));

    /// <summary>Commission with a QR payload (<c>MT:...</c>) or the 11-digit manual code. <paramref name="networkOnly"/> skips
    /// Bluetooth: for a device already on IP (shared from another ecosystem, or already commissioned once).</summary>
    public async Task<MatterNode> CommissionWithCodeAsync(string code, bool networkOnly = false, int? discoveryTimeoutSeconds = null, CancellationToken ct = default)
    {
        var args = new Dictionary<string, object?> { ["code"] = code.Trim() };
        if (networkOnly) args["network_only"] = true;
        if (discoveryTimeoutSeconds is > 0) args["discovery_timeout_s"] = discoveryTimeoutSeconds;
        return Remember(Deserialize<MatterNode>(await SendAsync("commission_with_code", args, ct).ConfigureAwait(false), "commission_with_code"));
    }

    public async Task<MatterNode> CommissionOnNetworkAsync(long setupPinCode, DiscoveryFilterType? filterType = null, object? filter = null, string? ipAddress = null, CancellationToken ct = default)
    {
        var args = new Dictionary<string, object?> { ["setup_pin_code"] = setupPinCode };
        if (filterType is not null) args["filter_type"] = (int)filterType;
        if (filter is not null) args["filter"] = filter;
        if (ipAddress is not null) args["ip_addr"] = ipAddress;
        return Remember(Deserialize<MatterNode>(await SendAsync("commission_on_network", args, ct).ConfigureAwait(false), "commission_on_network"));
    }

    /// <summary>Stores Wi-Fi credentials on the server for Bluetooth commissioning; write-only, the server never returns them.</summary>
    public Task SetWifiCredentialsAsync(string ssid, string password, string? id = null, CancellationToken ct = default)
    {
        var args = new Dictionary<string, object?> { ["ssid"] = ssid, ["credentials"] = password };
        if (id is not null) args["id"] = id;
        return SendAsync("set_wifi_credentials", args, ct);
    }

    public async Task<CommissioningWindow> OpenCommissioningWindowAsync(long nodeId, int timeoutSeconds = 300, CancellationToken ct = default) =>
        Deserialize<CommissioningWindow>(await SendAsync("open_commissioning_window", new { node_id = nodeId, timeout = timeoutSeconds }, ct).ConfigureAwait(false), "open_commissioning_window");

    /// <summary>Invokes a cluster command, e.g. <c>DeviceCommandAsync(node, 1, Clusters.OnOff, OnOffCommands.Toggle)</c>.</summary>
    public Task<JsonElement> DeviceCommandAsync(long nodeId, int endpointId, int clusterId, string commandName, object? payload = null, int? timedRequestTimeoutMs = null, CancellationToken ct = default)
    {
        var args = new Dictionary<string, object?>
        {
            ["node_id"] = nodeId,
            ["endpoint_id"] = endpointId,
            ["cluster_id"] = clusterId,
            ["command_name"] = commandName,
            ["payload"] = payload ?? new Dictionary<string, object?>(),
        };
        if (timedRequestTimeoutMs is not null) args["timed_request_timeout_ms"] = timedRequestTimeoutMs;
        return SendAsync("device_command", args, ct);
    }

    public Task<JsonElement> ReadAttributeAsync(long nodeId, string attributePath, CancellationToken ct = default) =>
        SendAsync("read_attribute", new { node_id = nodeId, attribute_path = attributePath }, ct);

    public Task<JsonElement> WriteAttributeAsync(long nodeId, string attributePath, object? value, CancellationToken ct = default) =>
        SendAsync("write_attribute", new { node_id = nodeId, attribute_path = attributePath, value }, ct);

    public async Task RemoveNodeAsync(long nodeId, CancellationToken ct = default)
    {
        await SendAsync("remove_node", new { node_id = nodeId }, ct).ConfigureAwait(false);
        _nodes.TryRemove(nodeId, out _);
    }

    public async Task<MatterNode> InterviewNodeAsync(long nodeId, CancellationToken ct = default) =>
        Remember(Deserialize<MatterNode>(await SendAsync("interview_node", new { node_id = nodeId }, ct).ConfigureAwait(false), "interview_node"));

    public async Task<bool> PingNodeAsync(long nodeId, int attempts = 1, CancellationToken ct = default)
    {
        var result = await SendAsync("ping_node", new { node_id = nodeId, attempts }, ct).ConfigureAwait(false);
        // The server answers with a map of ip -> reachable; any true means the node answered.
        if (result.ValueKind == JsonValueKind.Object)
        {
            foreach (var p in result.EnumerateObject())
                if (p.Value.ValueKind == JsonValueKind.True) return true;
            return false;
        }
        return result.ValueKind == JsonValueKind.True;
    }

    /// <summary>Any command, raw: the escape hatch for the ones without a typed method.</summary>
    public async Task<JsonElement> SendAsync(string command, object? args, CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!IsConnected)
            throw new MatterServerDisconnectedException($"Not connected to {Url}.");

        var id = Interlocked.Increment(ref _nextMessageId).ToString();
        var tcs = new TaskCompletionSource<JsonElement>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[id] = tcs;
        try
        {
            var frame = JsonSerializer.Serialize(new { message_id = id, command, args }, Json);
            await _transport.SendAsync(frame, ct).ConfigureAwait(false);
            using var registration = ct.Register(() => tcs.TrySetCanceled(ct));
            try
            {
                return await tcs.Task.WaitAsync(CommandTimeout, ct).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                throw new TimeoutException($"{command}: no reply from {Url} within {CommandTimeout.TotalSeconds:0} s.");
            }
        }
        finally
        {
            _pending.TryRemove(id, out _);
        }
    }

    // ----- receive side -----

    private async Task ReceiveLoopAsync(CancellationToken ct)
    {
        Exception? fault = null;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                var text = await _transport.ReceiveAsync(ct).ConfigureAwait(false);
                if (text is null)
                    break;
                try
                {
                    Dispatch(text);
                }
                catch (Exception ex) when (ex is JsonException or InvalidOperationException or KeyNotFoundException)
                {
                    // One malformed frame must not take the connection down; the next one may be fine.
                    EventReceived?.Invoke(this, new MatterEventArgs("client_parse_error", JsonSerializer.SerializeToElement(new { error = ex.Message, frame = text })));
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (Exception ex)
        {
            fault = ex;
        }
        finally
        {
            IsConnected = false;
            var reason = new MatterServerDisconnectedException($"Connection to {Url} closed.", fault);
            foreach (var pending in _pending.Values)
                pending.TrySetException(reason);
            _pending.Clear();
            _serverInfoArrived.TrySetException(reason);
            Disconnected?.Invoke(this, fault);
        }
    }

    private void Dispatch(string text)
    {
        using var doc = JsonDocument.Parse(text);
        var root = doc.RootElement;

        if (root.TryGetProperty("message_id", out var idElement))
        {
            var id = idElement.ValueKind == JsonValueKind.String ? idElement.GetString()! : idElement.GetRawText();
            if (!_pending.TryGetValue(id, out var tcs))
                return;
            if (root.TryGetProperty("error_code", out var code))
            {
                var details = root.TryGetProperty("details", out var d) && d.ValueKind == JsonValueKind.String ? d.GetString()! : "unknown error";
                tcs.TrySetException(new MatterServerException(
                    CommandNameOf(id), code.GetInt32(), details,
                    root.TryGetProperty("status", out var s) && s.ValueKind == JsonValueKind.Number ? s.GetInt32() : null,
                    root.TryGetProperty("cluster_status", out var cs) && cs.ValueKind == JsonValueKind.Number ? cs.GetInt32() : null,
                    root.TryGetProperty("reason", out var r) && r.ValueKind == JsonValueKind.String ? r.GetString() : null));
                return;
            }
            tcs.TrySetResult(root.TryGetProperty("result", out var result) ? result.Clone() : default);
            return;
        }

        if (root.TryGetProperty("event", out var eventName))
        {
            var name = eventName.GetString() ?? "";
            var data = root.TryGetProperty("data", out var dataElement) ? dataElement.Clone() : default;
            HandleEvent(name, data);
            EventReceived?.Invoke(this, new MatterEventArgs(name, data));
            return;
        }

        if (root.TryGetProperty("schema_version", out _))
        {
            ServerInfo = root.Deserialize<ServerInfo>(Json);
            _serverInfoArrived.TrySetResult(ServerInfo!);
        }
    }

    private void HandleEvent(string name, JsonElement data)
    {
        switch (name)
        {
            case "attribute_updated":
                if (data.ValueKind == JsonValueKind.Array && data.GetArrayLength() == 3)
                {
                    var nodeId = data[0].GetInt64();
                    var path = data[1].GetString() ?? "";
                    var value = data[2];
                    if (_nodes.TryGetValue(nodeId, out var node))
                        node.Apply(path, value);
                    AttributeUpdated?.Invoke(this, new AttributeUpdatedEventArgs(nodeId, path, value));
                }
                break;
            case "node_added":
            {
                var node = Remember(data.Deserialize<MatterNode>(Json)!);
                NodeAdded?.Invoke(this, node);
                break;
            }
            case "node_updated":
            {
                var node = Remember(data.Deserialize<MatterNode>(Json)!);
                NodeUpdated?.Invoke(this, node);
                break;
            }
            case "node_removed":
            {
                var nodeId = data.ValueKind == JsonValueKind.Number ? data.GetInt64() : long.Parse(data.GetString()!);
                _nodes.TryRemove(nodeId, out _);
                NodeRemoved?.Invoke(this, nodeId);
                break;
            }
        }
    }

    private async Task<IReadOnlyList<MatterNode>> NodesFromAsync(string command, object? args, CancellationToken ct)
    {
        var result = await SendAsync(command, args, ct).ConfigureAwait(false);
        var nodes = result.ValueKind == JsonValueKind.Array ? result.Deserialize<List<MatterNode>>(Json) ?? [] : [];
        foreach (var node in nodes)
            Remember(node);
        return nodes;
    }

    private MatterNode Remember(MatterNode node)
    {
        _nodes[node.NodeId] = node;
        return node;
    }

    private static T Deserialize<T>(JsonElement element, string command) =>
        element.ValueKind == JsonValueKind.Undefined || element.ValueKind == JsonValueKind.Null
            ? throw new MatterServerException(command, -1, "The server returned no result.")
            : element.Deserialize<T>(Json) ?? throw new MatterServerException(command, -1, "The server's result could not be read.");

    private static string CommandNameOf(string messageId) => $"command #{messageId}";

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        await _lifetime.CancelAsync().ConfigureAwait(false);
        try
        {
            await _transport.CloseAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Closing is best effort.
        }
        if (_receiveLoop is not null)
        {
            try { await _receiveLoop.ConfigureAwait(false); } catch { /* reported through Disconnected */ }
        }
        await _transport.DisposeAsync().ConfigureAwait(false);
        _lifetime.Dispose();
    }
}
