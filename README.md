# MatterWire

A .NET client for [matterjs-server](https://github.com/matter-js/matterjs-server), the Open Home Foundation's Matter
controller server (matter.js underneath, CSA certified, the server behind Home Assistant's Matter add-on). MatterWire is
the wire between your .NET code and that server: the WebSocket JSON API, commands correlated by `message_id`, the
unsolicited `server_info` on connect, events, and a live map of nodes. BCL only (`ClientWebSocket` and `System.Text.Json`),
net10.0, MIT.

It also works against the archived python-matter-server (same API, schema 11+), but you should be on matterjs-server.

MatterWire is a community project. It is not affiliated with the Open Home Foundation, the matter.js project or the
Connectivity Standards Alliance.

## Install

```
dotnet add package MatterWire
```

(Not on NuGet yet: until then, clone https://github.com/coleblarson/MatterWire and reference `MatterWire/MatterWire.csproj`,
or add the repository as a git submodule, which is how Shop-O-Matic consumes it today.)

## Use

```csharp
using MatterWire;

await using var client = new MatterServerClient(new Uri("ws://localhost:5580/ws"));
var info = await client.ConnectAsync();                 // waits for server_info
Console.WriteLine($"{info.SdkVersion}, schema {info.SchemaVersion}, bluetooth={info.BluetoothEnabled}");

client.AttributeUpdated += (_, e) =>
{
    if (e.Cluster == Clusters.OnOff && e.Attribute == OnOffAttributes.OnOff)
        Console.WriteLine($"node {e.NodeId} endpoint {e.Endpoint} is now {(e.Value.GetBoolean() ? "on" : "off")}");
};

var nodes = await client.StartListeningAsync();         // every node, and events from now on
foreach (var node in nodes)
    foreach (var endpoint in node.EndpointsWithCluster(Clusters.OnOff))
        Console.WriteLine($"{node.NodeId}/{endpoint}: {node.ProductName} '{node.NodeLabel}' on={node.GetBool(endpoint, Clusters.OnOff, OnOffAttributes.OnOff)}");

await client.DeviceCommandAsync(nodeId: 1, endpointId: 1, Clusters.OnOff, OnOffCommands.Toggle);
```

Commissioning:

```csharp
await client.SetWifiCredentialsAsync("ShopWiFi", "secret");          // once, for Bluetooth commissioning
var node = await client.CommissionWithCodeAsync("MT:Y.K90...", networkOnly: false);   // QR payload or 11-digit code
var shared = await client.CommissionWithCodeAsync("35325335079", networkOnly: true);  // a code another ecosystem issued
var window = await client.OpenCommissioningWindowAsync(node.NodeId);  // hand window.SetupManualCode to Google / Apple / HA
```

Errors from the server are `MatterServerException` (`ErrorCode`, `Details`, and when present the Matter `Status`,
`ClusterStatus`, and the commissioning `Reason`). A dropped socket fails every outstanding command with
`MatterServerDisconnectedException` and raises `Disconnected`. A command the server never answers fails with
`TimeoutException` after `CommandTimeout` (5 minutes by default). The default transport pings every 15 s and faults the socket
when a pong is 10 s late (`ClientWebSocketTransport(keepAliveInterval, keepAliveTimeout)` to change that), so a peer that
vanished without a close frame, a phone's suspended socket or a server that lost power, is noticed within about 25 s rather than
on the next send; disposing a client waits at most `CloseTimeout` (2 s) for the close handshake before tearing the socket down,
so a reconnect loop never hangs on a dead peer.

Anything without a typed method: `await client.SendAsync("get_matter_fabrics", new JsonObject { ["node_id"] = 1 })`.
Arguments are `System.Text.Json.Nodes` objects, never anonymous types: the client carries no reflection-based serialization
at all (its own frames go through a compile-time `JsonSerializerContext`), so it runs unchanged under full AOT (an iPhone app)
and in a trimmed build; the trim and AOT analyzers are on in the project and a reflection path fails the build.

## Node attributes

`MatterNode.Attributes` is keyed `"endpoint/cluster/attribute"` in decimal exactly as the server sends it (`"1/6/0"` =
endpoint 1, OnOff, OnOff). Helpers: `TryGetAttribute`, `GetBool/GetString/GetInt64`, `Endpoints`, `EndpointsWithCluster`,
`DeviceTypes(endpoint)`, `NodeLabel`, `VendorName`, `ProductName`, `SerialNumber`. The client applies `attribute_updated`
events to the node it already handed you, so the object stays current.

## Testing without a server

`InMemoryMatterTransport` is a pair of channels standing in for the socket: your test reads what the client sent with
`NextSentAsync()` and answers with `PushAsync(json)`. See `MatterWire.Tests`.

## Running the server

```
npm install matter-server
npx matter-server --storage-path ./data --listen-address 127.0.0.1 --bluetooth-adapter
```

The server has no authentication. Bind it to `127.0.0.1` or put a firewall or an authenticating reverse proxy in front of
it; MatterWire adds nothing on top. Linux and macOS are the supported hosts; Windows works for development.

## Staying in sync with the server

matterjs-server numbers its WebSocket API with a **schema version**, reported on every connect as `server_info.schema_version`
together with `min_supported_schema_version` (the oldest client it still serves). MatterWire pins what it was written for
in `SchemaCompatibility` (`WrittenFor` = 15, `FullFeaturesFrom` = 14, `Minimum` = 11, `TestedWithServer` = 1.6.2) and checks
it on every connect:

| Server | `client.Compatibility.Level` | What to do |
|---|---|---|
| schema 15 | `Ok` | nothing |
| newer schema | `Newer` (usable, warning) | read the server's `docs/websocket-api-schema-changelog.md`; update MatterWire |
| schema 11–13 | `Older` (usable, warning) | error frames lack `status` / `reason`; update the server when convenient |
| below 11, or the server's minimum above 15 | `Incompatible` | do not proceed; update one side |

The client never refuses on its own; read `client.Compatibility` after `ConnectAsync` and decide. `client.Versions` carries
the matter-server and matter.js versions parsed from `sdk_version`.

How the upstream moves, as of December 2026: schema bumps every month or two, every one backward compatible so far, with the
minimum held at 11 since the changelog began; stable server releases roughly monthly, nightlies daily
(`vX.Y.Z-alpha.0-YYYYMMDD-sha`); matter.js alphas every couple of days; the Matter specification itself two minor versions a
year (spring and autumn) with patch releases between, the server tracking it within a release or two (1.6.x supports
Matter 1.6.1). There is no published deprecation policy, so the pin plus this check is the policy.

## Status

0.1.1, written December 2026 against matterjs-server 1.6 (schema 15). The protocol surface is covered by tests against a
scripted server; the first real devices are two SONOFF M5 Matter switches in the author's workshop.

0.1.1 (January 2027): command arguments are `JsonNode`s instead of `object` (`SendAsync`, `DeviceCommandAsync`'s payload,
`WriteAttributeAsync`'s value, `CommissionOnNetworkAsync`'s filter) and the frames are read through a generated serializer
context, so the library is AOT- and trim-clean; the package is marked `IsAotCompatible` (trimmable, with the trim, AOT and
single-file analyzers guarding it). The wire shape is unchanged.

## Build

```
dotnet build MatterWire.slnx
dotnet test MatterWire.slnx
dotnet pack MatterWire/MatterWire.csproj -c Release
```
