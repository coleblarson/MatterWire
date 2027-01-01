using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;

namespace MatterWire;

/// <summary>
/// One WebSocket to a matterjs-server (or the python-matter-server it replaced; same API). Call <see cref="ConnectAsync"/>,
/// which completes once the server's unsolicited <c>server_info</c> frame has arrived, then <see cref="StartListeningAsync"/>
/// to receive every node and subscribe this connection to events; from then on <see cref="Nodes"/> is kept current and the
/// typed events fire. Commands are correlated by <c>message_id</c>, so any number may be in flight. One connection per
/// instance: after a failure, dispose and create a new client. Thread-safe; events are raised on the receive loop's thread,
/// so a UI marshals them itself, and an exception thrown by a subscriber is caught and recorded in
/// <see cref="LastHandlerError"/> rather than dropping the connection.
/// </summary>
/// <remarks>
/// Frames are built as <see cref="JsonObject"/>s and read through <see cref="MatterWireJson"/>, a compile-time serializer
/// context: no reflection anywhere, so the client runs under full AOT (an iPhone app) and a trimmed build exactly as it runs
/// on the desktop.
/// </remarks>
public sealed class MatterServerClient : IAsyncDisposable
{
    /// <summary>Commands whose result is a list of nodes / one node. Their results are folded into <see cref="Nodes"/> on the
    /// receive thread, BEFORE the awaiting caller resumes, so an event that follows the reply in the stream can never be applied
    /// to a node that is not there yet or be overwritten by a stale snapshot afterwards.</summary>
    private static readonly HashSet<string> NodeListCommands = new(StringComparer.Ordinal) { "start_listening", "get_nodes" };
    private static readonly HashSet<string> NodeCommands = new(StringComparer.Ordinal) { "get_node", "commission_with_code", "commission_on_network", "interview_node" };

    private readonly IMatterTransport _transport;
    private readonly ConcurrentDictionary<string, Pending> _pending = new();
    private readonly ConcurrentDictionary<long, MatterNode> _nodes = new();
    private readonly CancellationTokenSource _lifetime = new();
    private readonly TaskCompletionSource<ServerInfo> _serverInfoArrived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private Task? _receiveLoop;
    private long _nextMessageId;
    private bool _connectStarted;
    private bool _disposed;

    private sealed record Pending(string Command, TaskCompletionSource<JsonElement> Tcs);

    public MatterServerClient(Uri url, IMatterTransport? transport = null)
    {
        Url = url;
        _transport = transport ?? new ClientWebSocketTransport();
    }

    public Uri Url { get; }

    /// <summary>What the server last said about itself: the <c>server_info</c> frame on connect, refreshed by every
    /// <c>server_info_updated</c> event (e.g. after <see cref="SetWifiCredentialsAsync"/>). Null until <see cref="ConnectAsync"/> completes.</summary>
    public ServerInfo? ServerInfo { get; private set; }

    /// <summary>How the server's API schema compares with what MatterWire was written for (<see cref="SchemaCompatibility"/>);
    /// computed from every <c>server_info</c>. Null until connected. Consumers decide what to do with
    /// <see cref="SchemaCompatibilityLevel.Incompatible"/>; this client does not refuse on its own.</summary>
    public SchemaCheck? Compatibility { get; private set; }

    /// <summary>The server and matter.js versions parsed out of <c>server_info.sdk_version</c>.</summary>
    public ServerVersions? Versions { get; private set; }

    public bool IsConnected { get; private set; }

    /// <summary>
    /// The longest any one command may wait for its reply before failing with <see cref="TimeoutException"/>. A safety net,
    /// not a tuning knob: the server answers most commands in milliseconds and commissioning within its own 3-minute
    /// discovery window, so the default is generous. Pass a shorter <c>CancellationToken</c> for interactive commands.
    /// Without it, a frame the client could not parse (see <c>client_parse_error</c> on <see cref="EventReceived"/>) would
    /// leave the caller awaiting forever.
    /// </summary>
    public TimeSpan CommandTimeout { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>The last exception thrown by one of this client's event subscribers; the connection survives it.</summary>
    public Exception? LastHandlerError { get; private set; }

    /// <summary>Every node the server reported, by id, kept current after <see cref="StartListeningAsync"/>.</summary>
    public IReadOnlyDictionary<long, MatterNode> Nodes => _nodes;

    public event EventHandler<AttributeUpdatedEventArgs>? AttributeUpdated;
    public event EventHandler<MatterNode>? NodeAdded;
    public event EventHandler<MatterNode>? NodeUpdated;
    public event EventHandler<long>? NodeRemoved;
    /// <summary>The server's <c>server_info_updated</c>: Wi-Fi / Thread credentials stored, Bluetooth state changed.</summary>
    public event EventHandler<ServerInfo>? ServerInfoUpdated;
    /// <summary>Every event frame, including the typed ones above, for anything without a typed surface.</summary>
    public event EventHandler<MatterEventArgs>? EventReceived;
    /// <summary>The socket closed, cleanly (null) or not (the exception). Pending commands have already been failed.</summary>
    public event EventHandler<Exception?>? Disconnected;

    /// <summary>Opens the socket and waits for <c>server_info</c>. Call once per instance.</summary>
    public async Task<ServerInfo> ConnectAsync(CancellationToken ct = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_connectStarted)
        {
            if (IsConnected && ServerInfo is not null)
                return ServerInfo;
            throw new InvalidOperationException("This client has already been connected once; dispose it and create a new one.");
        }
        _connectStarted = true;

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
            // Not a matterjs-server endpoint (or a very sick one): give the socket back rather than leaving a half-open client.
            IsConnected = false;
            await CloseTransportAsync().ConfigureAwait(false);
            throw new MatterServerDisconnectedException($"No server_info from {Url} within 15 s: is that a matterjs-server endpoint?");
        }
    }

    /// <summary>How long a close handshake may take before the socket is simply torn down. A peer that is gone (a phone's
    /// suspended socket, a server that lost power) never answers the close frame, and a caller disposing the client to
    /// reconnect must not wait on TCP's own timeouts for it.</summary>
    public static readonly TimeSpan CloseTimeout = TimeSpan.FromSeconds(2);

    private async Task CloseTransportAsync()
    {
        using var bound = new CancellationTokenSource(CloseTimeout);
        try
        {
            await _transport.CloseAsync(bound.Token).ConfigureAwait(false);
        }
        catch
        {
            // Closing is best effort; a cancelled ClientWebSocket close aborts the socket, which is what we want from a dead peer.
        }
    }

    // ----- commands -----

    public Task<IReadOnlyList<MatterNode>> StartListeningAsync(CancellationToken ct = default) =>
        NodesFromAsync("start_listening", null, ct);

    public Task<IReadOnlyList<MatterNode>> GetNodesAsync(bool onlyAvailable = false, CancellationToken ct = default) =>
        NodesFromAsync("get_nodes", new JsonObject { ["only_available"] = onlyAvailable }, ct);

    public async Task<MatterNode> GetNodeAsync(long nodeId, CancellationToken ct = default) =>
        NodeFrom(await SendCoreAsync("get_node", new JsonObject { ["node_id"] = nodeId }, ct).ConfigureAwait(false), "get_node");

    /// <summary>Commission with a QR payload (<c>MT:...</c>) or the 11-digit manual code. <paramref name="networkOnly"/> skips
    /// Bluetooth: for a device already on IP (shared from another ecosystem, or already commissioned once).</summary>
    public async Task<MatterNode> CommissionWithCodeAsync(string code, bool networkOnly = false, int? discoveryTimeoutSeconds = null, CancellationToken ct = default)
    {
        var args = new JsonObject { ["code"] = code.Trim() };
        if (networkOnly) args["network_only"] = true;
        if (discoveryTimeoutSeconds is > 0) args["discovery_timeout_s"] = discoveryTimeoutSeconds.Value;
        return NodeFrom(await SendCoreAsync("commission_with_code", args, ct).ConfigureAwait(false), "commission_with_code");
    }

    /// <summary>Commission a device already on the network by its setup PIN, optionally narrowed by a discovery
    /// <paramref name="filter"/> (the value the server expects for the chosen <paramref name="filterType"/>) or an address.</summary>
    public async Task<MatterNode> CommissionOnNetworkAsync(long setupPinCode, DiscoveryFilterType? filterType = null, JsonNode? filter = null, string? ipAddress = null, CancellationToken ct = default)
    {
        var args = new JsonObject { ["setup_pin_code"] = setupPinCode };
        if (filterType is not null) args["filter_type"] = (int)filterType;
        if (filter is not null) args["filter"] = filter.DeepClone();
        if (ipAddress is not null) args["ip_addr"] = ipAddress;
        return NodeFrom(await SendCoreAsync("commission_on_network", args, ct).ConfigureAwait(false), "commission_on_network");
    }

    /// <summary>Stores Wi-Fi credentials on the server for Bluetooth commissioning; write-only, the server never returns them.
    /// The server answers with <c>server_info_updated</c>, after which <see cref="ServerInfo"/> shows <c>WifiCredentialsSet</c>.</summary>
    public Task SetWifiCredentialsAsync(string ssid, string password, string? id = null, CancellationToken ct = default)
    {
        var args = new JsonObject { ["ssid"] = ssid, ["credentials"] = password };
        if (id is not null) args["id"] = id;
        return SendCoreAsync("set_wifi_credentials", args, ct);
    }

    public async Task<CommissioningWindow> OpenCommissioningWindowAsync(long nodeId, int timeoutSeconds = 300, CancellationToken ct = default) =>
        Deserialize(await SendCoreAsync("open_commissioning_window", new JsonObject { ["node_id"] = nodeId, ["timeout"] = timeoutSeconds }, ct).ConfigureAwait(false),
            MatterWireJson.Default.CommissioningWindow, "open_commissioning_window");

    /// <summary>Invokes a cluster command, e.g. <c>DeviceCommandAsync(node, 1, Clusters.OnOff, OnOffCommands.Toggle)</c>. The
    /// <paramref name="payload"/> is the command's fields as the server's TLV-to-JSON rendering spells them; none means <c>{}</c>.</summary>
    public Task<JsonElement> DeviceCommandAsync(long nodeId, int endpointId, int clusterId, string commandName, JsonNode? payload = null, int? timedRequestTimeoutMs = null, CancellationToken ct = default)
    {
        var args = new JsonObject
        {
            ["node_id"] = nodeId,
            ["endpoint_id"] = endpointId,
            ["cluster_id"] = clusterId,
            ["command_name"] = commandName,
            ["payload"] = payload?.DeepClone() ?? new JsonObject(),
        };
        if (timedRequestTimeoutMs is not null) args["timed_request_timeout_ms"] = timedRequestTimeoutMs.Value;
        return SendCoreAsync("device_command", args, ct);
    }

    public Task<JsonElement> ReadAttributeAsync(long nodeId, string attributePath, CancellationToken ct = default) =>
        SendCoreAsync("read_attribute", new JsonObject { ["node_id"] = nodeId, ["attribute_path"] = attributePath }, ct);

    /// <summary>Writes an attribute. A null <paramref name="value"/> sends no value at all (the server then refuses), as the
    /// first release did; writing a JSON null is <c>JsonValue.Create((object?)null)</c>'s job when a cluster wants one.</summary>
    public Task<JsonElement> WriteAttributeAsync(long nodeId, string attributePath, JsonNode? value, CancellationToken ct = default)
    {
        var args = new JsonObject { ["node_id"] = nodeId, ["attribute_path"] = attributePath };
        if (value is not null) args["value"] = value.DeepClone();
        return SendCoreAsync("write_attribute", args, ct);
    }

    public async Task RemoveNodeAsync(long nodeId, CancellationToken ct = default)
    {
        await SendCoreAsync("remove_node", new JsonObject { ["node_id"] = nodeId }, ct).ConfigureAwait(false);
        _nodes.TryRemove(nodeId, out _);
    }

    public async Task<MatterNode> InterviewNodeAsync(long nodeId, CancellationToken ct = default) =>
        NodeFrom(await SendCoreAsync("interview_node", new JsonObject { ["node_id"] = nodeId }, ct).ConfigureAwait(false), "interview_node");

    public async Task<bool> PingNodeAsync(long nodeId, int attempts = 1, CancellationToken ct = default)
    {
        var result = await SendCoreAsync("ping_node", new JsonObject { ["node_id"] = nodeId, ["attempts"] = attempts }, ct).ConfigureAwait(false);
        // The server answers with a map of ip -> reachable; any true means the node answered.
        if (result.ValueKind == JsonValueKind.Object)
        {
            foreach (var p in result.EnumerateObject())
                if (p.Value.ValueKind == JsonValueKind.True) return true;
            return false;
        }
        return result.ValueKind == JsonValueKind.True;
    }

    /// <summary>Sets the label other ecosystems show for this controller on a device's fabric list (the server's default is "Home").</summary>
    public Task SetDefaultFabricLabelAsync(string label, CancellationToken ct = default) =>
        SendCoreAsync("set_default_fabric_label", new JsonObject { ["label"] = label }, ct);

    /// <summary>Any command, raw: the escape hatch for the ones without a typed method. <paramref name="args"/> is the command's
    /// argument object (<c>new JsonObject { ["node_id"] = 1 }</c>), or null for a command that takes none; the node is copied,
    /// so one may be reused across calls.</summary>
    public Task<JsonElement> SendAsync(string command, JsonNode? args, CancellationToken ct = default) =>
        SendCoreAsync(command, args?.DeepClone(), ct);

    /// <summary>Sends <c>{"message_id", "command", "args"}</c> (no <c>args</c> key when null) and awaits the reply. The node
    /// passed becomes part of the frame, so callers hand over a fresh one.</summary>
    private async Task<JsonElement> SendCoreAsync(string command, JsonNode? args, CancellationToken ct)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (!IsConnected)
            throw new MatterServerDisconnectedException($"Not connected to {Url}.");

        var id = Interlocked.Increment(ref _nextMessageId).ToString();
        var tcs = new TaskCompletionSource<JsonElement>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[id] = new Pending(command, tcs);
        try
        {
            var frame = new JsonObject { ["message_id"] = id, ["command"] = command };
            if (args is not null) frame["args"] = args;
            await _transport.SendAsync(frame.ToJsonString(), ct).ConfigureAwait(false);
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
                catch (Exception ex)
                {
                    // One bad frame must not take the connection down; the next one may be fine. Subscribers of EventReceived
                    // see it as client_parse_error; a pending command that was waiting on this frame times out.
                    var detail = ToElement(new JsonObject { ["error"] = ex.Message, ["frame"] = text });
                    Raise(() => EventReceived?.Invoke(this, new MatterEventArgs("client_parse_error", detail)));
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
                pending.Tcs.TrySetException(reason);
            _pending.Clear();
            _serverInfoArrived.TrySetException(reason);
            Raise(() => Disconnected?.Invoke(this, fault));
        }
    }

    private void Dispatch(string text)
    {
        using var doc = JsonDocument.Parse(text);
        var root = doc.RootElement;

        if (root.TryGetProperty("message_id", out var idElement))
        {
            var id = idElement.ValueKind == JsonValueKind.String ? idElement.GetString()! : idElement.GetRawText();
            if (!_pending.TryGetValue(id, out var pending))
                return;
            if (root.TryGetProperty("error_code", out var code))
            {
                var details = root.TryGetProperty("details", out var d) && d.ValueKind == JsonValueKind.String ? d.GetString()! : "unknown error";
                pending.Tcs.TrySetException(new MatterServerException(
                    pending.Command, code.GetInt32(), details,
                    root.TryGetProperty("status", out var s) && s.ValueKind == JsonValueKind.Number ? s.GetInt32() : null,
                    root.TryGetProperty("cluster_status", out var cs) && cs.ValueKind == JsonValueKind.Number ? cs.GetInt32() : null,
                    root.TryGetProperty("reason", out var r) && r.ValueKind == JsonValueKind.String ? r.GetString() : null));
                return;
            }
            var result = root.TryGetProperty("result", out var resultElement) ? resultElement.Clone() : default;
            // Node-bearing replies are folded into the node map HERE, on the receive thread, before the caller resumes.
            if (NodeListCommands.Contains(pending.Command) && result.ValueKind == JsonValueKind.Array)
            {
                foreach (var element in result.EnumerateArray())
                    if (element.Deserialize(MatterWireJson.Default.MatterNode) is { } node) Remember(node);
            }
            else if (NodeCommands.Contains(pending.Command) && result.ValueKind == JsonValueKind.Object)
            {
                if (result.Deserialize(MatterWireJson.Default.MatterNode) is { } node) Remember(node);
            }
            pending.Tcs.TrySetResult(result);
            return;
        }

        if (root.TryGetProperty("event", out var eventName))
        {
            var name = eventName.GetString() ?? "";
            var data = root.TryGetProperty("data", out var dataElement) ? dataElement.Clone() : default;
            HandleEvent(name, data);
            Raise(() => EventReceived?.Invoke(this, new MatterEventArgs(name, data)));
            return;
        }

        if (root.TryGetProperty("schema_version", out _))
        {
            var info = root.Deserialize(MatterWireJson.Default.ServerInfo)!;
            ApplyServerInfo(info);
            _serverInfoArrived.TrySetResult(info);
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
                    Raise(() => AttributeUpdated?.Invoke(this, new AttributeUpdatedEventArgs(nodeId, path, value)));
                }
                break;
            case "node_added":
            {
                var node = Remember(data.Deserialize(MatterWireJson.Default.MatterNode)!);
                Raise(() => NodeAdded?.Invoke(this, node));
                break;
            }
            case "node_updated":
            {
                var node = Remember(data.Deserialize(MatterWireJson.Default.MatterNode)!);
                Raise(() => NodeUpdated?.Invoke(this, node));
                break;
            }
            case "node_removed":
            {
                var nodeId = data.ValueKind == JsonValueKind.Number ? data.GetInt64() : long.Parse(data.GetString()!);
                _nodes.TryRemove(nodeId, out _);
                Raise(() => NodeRemoved?.Invoke(this, nodeId));
                break;
            }
            case "server_info_updated":
            {
                if (data.ValueKind == JsonValueKind.Object && data.Deserialize(MatterWireJson.Default.ServerInfo) is { } info)
                {
                    ApplyServerInfo(info);
                    Raise(() => ServerInfoUpdated?.Invoke(this, info));
                }
                break;
            }
        }
    }

    private void ApplyServerInfo(ServerInfo info)
    {
        ServerInfo = info;
        Compatibility = SchemaCompatibility.Check(info);
        Versions = ServerVersions.Parse(info.SdkVersion);
    }

    /// <summary>A subscriber's exception must not end the receive loop; it is kept for inspection instead.</summary>
    private void Raise(Action invoke)
    {
        try
        {
            invoke();
        }
        catch (Exception ex)
        {
            LastHandlerError = ex;
        }
    }

    private async Task<IReadOnlyList<MatterNode>> NodesFromAsync(string command, JsonNode? args, CancellationToken ct)
    {
        var result = await SendCoreAsync(command, args, ct).ConfigureAwait(false);
        if (result.ValueKind != JsonValueKind.Array)
            return [];
        // Dispatch has already folded these into the map; hand back the live objects, in the server's order.
        var nodes = new List<MatterNode>();
        foreach (var element in result.EnumerateArray())
        {
            if (element.TryGetProperty("node_id", out var idElement) && idElement.TryGetInt64(out var id) && _nodes.TryGetValue(id, out var node))
                nodes.Add(node);
        }
        return nodes;
    }

    private MatterNode NodeFrom(JsonElement result, string command)
    {
        if (result.ValueKind == JsonValueKind.Object && result.TryGetProperty("node_id", out var idElement)
            && idElement.TryGetInt64(out var id) && _nodes.TryGetValue(id, out var node))
            return node;
        // Not folded by Dispatch (should not happen): parse it here as a fallback.
        return Remember(Deserialize(result, MatterWireJson.Default.MatterNode, command));
    }

    /// <summary>Adds a node, or merges a fresh snapshot into the object callers already hold, so references stay valid.</summary>
    private MatterNode Remember(MatterNode fresh) =>
        _nodes.AddOrUpdate(fresh.NodeId, fresh, (_, existing) =>
        {
            existing.MergeFrom(fresh);
            return existing;
        });

    private static T Deserialize<T>(JsonElement element, JsonTypeInfo<T> typeInfo, string command) =>
        element.ValueKind == JsonValueKind.Undefined || element.ValueKind == JsonValueKind.Null
            ? throw new MatterServerException(command, -1, "The server returned no result.")
            : element.Deserialize(typeInfo) ?? throw new MatterServerException(command, -1, "The server's result could not be read.");

    /// <summary>A node as an element (an event's payload), without the serializer: parse its own text.</summary>
    private static JsonElement ToElement(JsonNode node)
    {
        using var doc = JsonDocument.Parse(node.ToJsonString());
        return doc.RootElement.Clone();
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        await _lifetime.CancelAsync().ConfigureAwait(false);
        await CloseTransportAsync().ConfigureAwait(false);
        if (_receiveLoop is not null)
        {
            // The receive loop ends when the close lands or the socket is aborted; the bound is for a transport that does neither.
            try { await _receiveLoop.WaitAsync(CloseTimeout).ConfigureAwait(false); } catch { /* reported through Disconnected */ }
        }
        await _transport.DisposeAsync().ConfigureAwait(false);
        _lifetime.Dispose();
    }
}
