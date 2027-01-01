using System.Text.Json;
using System.Text.Json.Nodes;
using Xunit;

namespace MatterWire.Tests;

/// <summary>A scripted matterjs-server on the far end of an <see cref="InMemoryMatterTransport"/>.</summary>
internal sealed class FakeServer : IAsyncDisposable
{
    public const string ServerInfoFrame =
        """{"fabric_id":1234567890,"compressed_fabric_id":9876543210,"schema_version":15,"min_supported_schema_version":11,"sdk_version":"matter-server/1.4.0 (matter.js/0.17.5)","wifi_credentials_set":false,"thread_credentials_set":false,"bluetooth_enabled":true}""";

    public const string SwitchNodeJson =
        // Dates in the server's real shape: local time, no offset, six fractional digits.
        """{"node_id":7,"date_commissioned":"2026-12-27T12:00:00.000000","last_interview":"2026-12-27T12:00:05.250000","interview_version":6,"available":true,"is_bridge":false,"attributes":{"0/29/0":[{"0":22,"1":1}],"0/40/1":"SONOFF","0/40/3":"M5-1C-86","0/40/5":"","1/29/0":[{"0":256,"1":3}],"1/6/0":false,"1/6/16385":0}}""";

    public InMemoryMatterTransport Transport { get; } = new();
    public MatterServerClient Client { get; }

    public FakeServer()
    {
        Client = new MatterServerClient(new Uri("ws://test:5580/ws"), Transport);
    }

    public async Task<ServerInfo> ConnectAsync()
    {
        var connect = Client.ConnectAsync();
        await Transport.PushAsync(ServerInfoFrame);
        return await connect;
    }

    /// <summary>Awaits the client's next command, asserts its name, and answers with the given result JSON.</summary>
    public async Task<JsonElement> AnswerAsync(string expectedCommand, string resultJson)
    {
        var sent = await Transport.NextSentAsync().WaitAsync(TimeSpan.FromSeconds(5));
        using var doc = JsonDocument.Parse(sent);
        Assert.Equal(expectedCommand, doc.RootElement.GetProperty("command").GetString());
        var id = doc.RootElement.GetProperty("message_id").GetString();
        await Transport.PushAsync($$"""{"message_id":"{{id}}","result":{{resultJson}}}""");
        return doc.RootElement.TryGetProperty("args", out var args) ? args.Clone() : default;
    }

    public async Task FailAsync(string expectedCommand, int errorCode, string details, string? extra = null)
    {
        var sent = await Transport.NextSentAsync().WaitAsync(TimeSpan.FromSeconds(5));
        using var doc = JsonDocument.Parse(sent);
        Assert.Equal(expectedCommand, doc.RootElement.GetProperty("command").GetString());
        var id = doc.RootElement.GetProperty("message_id").GetString();
        await Transport.PushAsync($$"""{"message_id":"{{id}}","error_code":{{errorCode}},"details":"{{details}}"{{(extra is null ? "" : "," + extra)}}}""");
    }

    public ValueTask DisposeAsync() => Client.DisposeAsync();
}

public sealed class ConnectionTests
{
    [Fact]
    public async Task Server_info_from_a_fabric_with_a_64_bit_compressed_id_parses()
    {
        // Verbatim from matter-server 1.6.2 on 2027-01-01: a compressed fabric id above long.MaxValue, and the three fields
        // (fabric_index, ble_proxy_enabled, controller_node_id) that 1.6 added. A long here made the frame unparsable and the
        // connect wait out its 15 s for a server_info that had already arrived.
        await using var s = new FakeServer();
        var connect = s.Client.ConnectAsync();
        await s.Transport.PushAsync("""{"fabric_id":1,"compressed_fabric_id":16698255991437995171,"fabric_index":1,"schema_version":15,"min_supported_schema_version":11,"sdk_version":"matter-server/1.6.2 (matter.js/0.18.2)","wifi_credentials_set":false,"thread_credentials_set":false,"bluetooth_enabled":true,"ble_proxy_enabled":false,"controller_node_id":112233}""");
        var info = await connect.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(16698255991437995171UL, info.CompressedFabricId);
        Assert.Equal(1UL, info.FabricId);
        Assert.Equal(1, info.FabricIndex);
        Assert.Equal(112233, info.ControllerNodeId);
        Assert.False(info.BleProxyEnabled);
        Assert.True(info.BluetoothEnabled);
    }

    [Fact]
    public async Task Connect_waits_for_server_info()
    {
        await using var s = new FakeServer();
        var info = await s.ConnectAsync();
        Assert.Equal(15, info.SchemaVersion);
        Assert.True(info.BluetoothEnabled);
        Assert.Equal(new Uri("ws://test:5580/ws"), s.Transport.ConnectedTo);
        Assert.Same(info, s.Client.ServerInfo);
    }

    [Fact]
    public async Task Commands_carry_message_ids_and_results_come_back_to_the_right_caller()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();

        var a = s.Client.SendAsync("ping_node", new JsonObject { ["node_id"] = 1, ["attempts"] = 1 });
        var b = s.Client.SendAsync("get_fabric_label", null);

        // Answer out of order.
        var first = await s.Transport.NextSentAsync();
        var second = await s.Transport.NextSentAsync();
        var firstId = JsonDocument.Parse(first).RootElement.GetProperty("message_id").GetString();
        var secondId = JsonDocument.Parse(second).RootElement.GetProperty("message_id").GetString();
        await s.Transport.PushAsync($$"""{"message_id":"{{secondId}}","result":"Home"}""");
        await s.Transport.PushAsync("{\"message_id\":\"" + firstId + "\",\"result\":{\"192.168.1.5\":true}}");

        Assert.Equal("Home", (await b).GetString());
        Assert.True((await a).GetProperty("192.168.1.5").GetBoolean());
    }

    [Fact]
    public async Task Error_frames_become_exceptions_with_the_server_fields()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();

        var task = s.Client.CommissionWithCodeAsync("35325335079", networkOnly: true);
        await s.FailAsync("commission_with_code", 1, "Commissioning failed", "\"reason\":\"not-discovered\"");

        var ex = await Assert.ThrowsAsync<MatterServerException>(() => task);
        Assert.Equal(1, ex.ErrorCode);
        Assert.Equal("not-discovered", ex.Reason);
        Assert.Contains("Commissioning failed", ex.Message);
    }

    [Fact]
    public async Task A_closed_socket_fails_pending_commands_and_raises_Disconnected()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();
        var disconnected = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        s.Client.Disconnected += (_, _) => disconnected.TrySetResult(true);

        var pending = s.Client.GetNodesAsync();
        await s.Transport.NextSentAsync();
        s.Transport.Complete();

        await Assert.ThrowsAsync<MatterServerDisconnectedException>(() => pending);
        Assert.True(await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(s.Client.IsConnected);
    }
}

public sealed class NodeTests
{
    [Fact]
    public async Task Start_listening_returns_nodes_and_the_node_map_is_kept_current()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();

        var listening = s.Client.StartListeningAsync();
        var args = await s.AnswerAsync("start_listening", $"[{FakeServer.SwitchNodeJson}]");
        Assert.Equal(JsonValueKind.Undefined, args.ValueKind);   // no args for start_listening

        var nodes = await listening;
        var node = Assert.Single(nodes);
        Assert.Equal(7, node.NodeId);
        Assert.True(node.Available);
        Assert.Equal("SONOFF", node.VendorName);
        Assert.Equal("M5-1C-86", node.ProductName);
        Assert.Equal([1], node.EndpointsWithCluster(Clusters.OnOff));
        Assert.Equal([0, 1], node.Endpoints);
        Assert.Equal([DeviceTypes.OnOffLight], node.DeviceTypes(1));
        Assert.False(node.GetBool(1, Clusters.OnOff, OnOffAttributes.OnOff));

        // The physical button is pressed: the server pushes the new OnOff value.
        var updated = new TaskCompletionSource<AttributeUpdatedEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
        s.Client.AttributeUpdated += (_, e) => updated.TrySetResult(e);
        await s.Transport.PushAsync("""{"event":"attribute_updated","data":[7,"1/6/0",true]}""");

        var e = await updated.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(7, e.NodeId);
        Assert.Equal(1, e.Endpoint);
        Assert.Equal(Clusters.OnOff, e.Cluster);
        Assert.Equal(OnOffAttributes.OnOff, e.Attribute);
        Assert.True(e.Value.GetBoolean());
        Assert.True(s.Client.Nodes[7].GetBool(1, Clusters.OnOff, OnOffAttributes.OnOff));
        Assert.Same(node, s.Client.Nodes[7]);
    }

    [Fact]
    public async Task Node_removed_event_drops_the_node()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();
        var listening = s.Client.StartListeningAsync();
        await s.AnswerAsync("start_listening", $"[{FakeServer.SwitchNodeJson}]");
        await listening;

        var removed = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        s.Client.NodeRemoved += (_, id) => removed.TrySetResult(id);
        await s.Transport.PushAsync("""{"event":"node_removed","data":7}""");

        Assert.Equal(7, await removed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Empty(s.Client.Nodes);
    }
}

public sealed class CommandShapeTests
{
    [Fact]
    public async Task Device_command_toggle_has_the_documented_shape()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();

        var task = s.Client.DeviceCommandAsync(7, 1, Clusters.OnOff, OnOffCommands.Toggle);
        var args = await s.AnswerAsync("device_command", "null");
        await task;

        Assert.Equal(7, args.GetProperty("node_id").GetInt64());
        Assert.Equal(1, args.GetProperty("endpoint_id").GetInt32());
        Assert.Equal(6, args.GetProperty("cluster_id").GetInt32());
        Assert.Equal("Toggle", args.GetProperty("command_name").GetString());
        Assert.Equal(JsonValueKind.Object, args.GetProperty("payload").ValueKind);
        Assert.False(args.TryGetProperty("timed_request_timeout_ms", out _));
    }

    [Fact]
    public async Task Commission_with_code_only_sends_network_only_when_asked()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();

        var ble = s.Client.CommissionWithCodeAsync(" MT:Y.K9042C00KA0648G00 ");
        var bleArgs = await s.AnswerAsync("commission_with_code", FakeServer.SwitchNodeJson);
        Assert.Equal(7, (await ble).NodeId);
        Assert.Equal("MT:Y.K9042C00KA0648G00", bleArgs.GetProperty("code").GetString());
        Assert.False(bleArgs.TryGetProperty("network_only", out _));

        var shared = s.Client.CommissionWithCodeAsync("35325335079", networkOnly: true, discoveryTimeoutSeconds: 60);
        var sharedArgs = await s.AnswerAsync("commission_with_code", FakeServer.SwitchNodeJson);
        await shared;
        Assert.True(sharedArgs.GetProperty("network_only").GetBoolean());
        Assert.Equal(60, sharedArgs.GetProperty("discovery_timeout_s").GetInt32());
        Assert.Single(s.Client.Nodes);
    }

    [Fact]
    public async Task Open_commissioning_window_parses_the_codes()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();

        var task = s.Client.OpenCommissioningWindowAsync(7, 180);
        var args = await s.AnswerAsync("open_commissioning_window",
            """{"setup_pin_code":12345678,"setup_manual_code":"35325335079","setup_qr_code":"MT:Y.ABCDEFG123456789","discriminator":3840,"vendor_id":65521,"product_id":32768,"commissioning_timeout":180}""");
        var window = await task;

        Assert.Equal(180, args.GetProperty("timeout").GetInt32());
        Assert.Equal("35325335079", window.SetupManualCode);
        Assert.Equal(3840, window.Discriminator);
    }

    [Fact]
    public async Task Remove_node_forgets_the_node_locally()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();
        var listening = s.Client.StartListeningAsync();
        await s.AnswerAsync("start_listening", $"[{FakeServer.SwitchNodeJson}]");
        await listening;

        var remove = s.Client.RemoveNodeAsync(7);
        await s.AnswerAsync("remove_node", "null");
        await remove;
        Assert.Empty(s.Client.Nodes);
    }
}
