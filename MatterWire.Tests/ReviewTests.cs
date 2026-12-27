using System.Text.Json;
using Xunit;

namespace MatterWire.Tests;

/// <summary>Tests written from the 2026-12-27 adversarial review: each one failed (or would have) against the first cut.</summary>
public sealed class ReviewTests
{
    /// <summary>The server's real date shape: local time, no offset, six fractional digits.</summary>
    private const string RealDateNode =
        """{"node_id":3,"date_commissioned":"2026-12-27T14:03:05.123000","last_interview":"2026-12-27T14:03:09.000000","interview_version":6,"available":true,"is_bridge":false,"attributes":{"0/40/3":"M5-1C-86","1/6/0":true}}""";

    [Fact]
    public async Task Server_info_updated_refreshes_ServerInfo_and_raises_its_event()
    {
        await using var s = new FakeServer();
        var info = await s.ConnectAsync();
        Assert.False(info.WifiCredentialsSet);

        var updated = new TaskCompletionSource<ServerInfo>(TaskCreationOptions.RunContinuationsAsynchronously);
        s.Client.ServerInfoUpdated += (_, i) => updated.TrySetResult(i);
        await s.Transport.PushAsync("""{"event":"server_info_updated","data":{"fabric_id":1234567890,"compressed_fabric_id":9876543210,"schema_version":15,"min_supported_schema_version":11,"sdk_version":"matter-server/1.4.0 (matter.js/0.17.5)","wifi_credentials_set":true,"thread_credentials_set":false,"bluetooth_enabled":true}}""");

        var fresh = await updated.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(fresh.WifiCredentialsSet);
        Assert.True(s.Client.ServerInfo!.WifiCredentialsSet);
    }

    [Fact]
    public async Task A_throwing_subscriber_does_not_drop_the_connection()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();
        var listening = s.Client.StartListeningAsync();
        await s.AnswerAsync("start_listening", $"[{FakeServer.SwitchNodeJson}]");
        await listening;

        var disconnected = false;
        s.Client.Disconnected += (_, _) => disconnected = true;
        var second = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        s.Client.AttributeUpdated += (_, _) =>
        {
            if (Interlocked.Increment(ref calls) == 1) throw new InvalidOperationException("a bad handler");
            second.TrySetResult(true);
        };

        await s.Transport.PushAsync("""{"event":"attribute_updated","data":[7,"1/6/0",true]}""");
        await s.Transport.PushAsync("""{"event":"attribute_updated","data":[7,"1/6/0",false]}""");

        Assert.True(await second.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.False(disconnected);
        Assert.True(s.Client.IsConnected);
        Assert.IsType<InvalidOperationException>(s.Client.LastHandlerError);
        Assert.False(s.Client.Nodes[7].GetBool(1, Clusters.OnOff, OnOffAttributes.OnOff));
    }

    [Fact]
    public async Task An_event_right_behind_the_start_listening_reply_is_applied_to_the_node_the_caller_receives()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();

        var listening = s.Client.StartListeningAsync();
        var sent = await s.Transport.NextSentAsync();
        var id = JsonDocument.Parse(sent).RootElement.GetProperty("message_id").GetString();
        // Reply (switch off) immediately followed by the event (switch on), as the server would stream them.
        await s.Transport.PushAsync($$"""{"message_id":"{{id}}","result":[{{FakeServer.SwitchNodeJson}}]}""");
        await s.Transport.PushAsync("""{"event":"attribute_updated","data":[7,"1/6/0",true]}""");

        var node = Assert.Single(await listening);
        // Give the receive loop a moment to process the event; the node object must be the one in the map and must show "on".
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (node.GetBool(1, Clusters.OnOff, OnOffAttributes.OnOff) != true && DateTime.UtcNow < deadline)
            await Task.Delay(10);
        Assert.True(node.GetBool(1, Clusters.OnOff, OnOffAttributes.OnOff));
        Assert.Same(node, s.Client.Nodes[7]);
    }

    [Fact]
    public async Task A_fresh_snapshot_merges_into_the_node_object_callers_hold()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();
        var listening = s.Client.StartListeningAsync();
        await s.AnswerAsync("start_listening", $"[{FakeServer.SwitchNodeJson}]");
        var node = Assert.Single(await listening);

        var interview = s.Client.InterviewNodeAsync(7);
        await s.AnswerAsync("interview_node", FakeServer.SwitchNodeJson.Replace("\"1/6/0\":false", "\"1/6/0\":true").Replace("\"available\":true", "\"available\":false"));
        var returned = await interview;

        Assert.Same(node, returned);
        Assert.True(node.GetBool(1, Clusters.OnOff, OnOffAttributes.OnOff));
        Assert.False(node.Available);
    }

    [Fact]
    public async Task Connect_after_a_server_info_timeout_throws_instead_of_returning_a_null_ServerInfo()
    {
        var transport = new InMemoryMatterTransport();
        await using var client = new MatterServerClient(new Uri("ws://test:5580/ws"), transport);
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(300));
        // No server_info ever arrives; the caller's token gives up first (the client's own guard is 15 s).
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => client.ConnectAsync(cts.Token));

        await Assert.ThrowsAsync<InvalidOperationException>(() => client.ConnectAsync());
    }

    [Fact]
    public async Task Exceptions_name_the_command_that_failed()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();
        var task = s.Client.DeviceCommandAsync(7, 1, Clusters.OnOff, OnOffCommands.On);
        await s.FailAsync("device_command", 9, "Node 7 is not available");
        var ex = await Assert.ThrowsAsync<MatterServerException>(() => task);
        Assert.Equal("device_command", ex.Command);
        Assert.StartsWith("device_command:", ex.Message);
    }

    [Fact]
    public async Task The_servers_real_date_format_parses_as_local_time()
    {
        await using var s = new FakeServer();
        await s.ConnectAsync();
        var listening = s.Client.StartListeningAsync();
        await s.AnswerAsync("start_listening", $"[{RealDateNode}]");
        var node = Assert.Single(await listening);

        Assert.NotNull(node.DateCommissioned);
        var local = node.DateCommissioned!.Value;
        Assert.Equal(new DateTime(2026, 12, 27, 14, 3, 5, 123), local.DateTime);
        Assert.Equal(TimeZoneInfo.Local.GetUtcOffset(local.DateTime), local.Offset);
    }
}
