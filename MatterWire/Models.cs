using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace MatterWire;

/// <summary>
/// The frame the server pushes the moment a WebSocket connects, before any command. The fabric ids are Matter's 64-bit
/// UNSIGNED identifiers: the compressed fabric id is a random 64 bits with the high bit set half the time, and a <c>long</c>
/// here made the whole frame unparsable for such a fabric, so the client sat waiting for a server_info that had already
/// arrived (found 2027-01-01 against a fresh fabric; the fabric of 2026-12-27 happened to draw a low one).
/// </summary>
public sealed record ServerInfo
{
    [JsonPropertyName("fabric_id")] public ulong FabricId { get; init; }
    [JsonPropertyName("compressed_fabric_id")] public ulong CompressedFabricId { get; init; }
    [JsonPropertyName("fabric_index")] public int? FabricIndex { get; init; }
    [JsonPropertyName("schema_version")] public int SchemaVersion { get; init; }
    [JsonPropertyName("min_supported_schema_version")] public int MinSupportedSchemaVersion { get; init; }
    [JsonPropertyName("sdk_version")] public string SdkVersion { get; init; } = "";
    [JsonPropertyName("wifi_credentials_set")] public bool WifiCredentialsSet { get; init; }
    [JsonPropertyName("thread_credentials_set")] public bool ThreadCredentialsSet { get; init; }
    [JsonPropertyName("bluetooth_enabled")] public bool BluetoothEnabled { get; init; }
    [JsonPropertyName("ble_proxy_enabled")] public bool BleProxyEnabled { get; init; }
    /// <summary>The controller's own node id on the fabric (112233 by default in matter-server 1.6).</summary>
    [JsonPropertyName("controller_node_id")] public long? ControllerNodeId { get; init; }
}

/// <summary>
/// One commissioned node as the server reports it. <see cref="Attributes"/> is keyed <c>"endpoint/cluster/attribute"</c>
/// (decimal, e.g. <c>"1/6/0"</c> is endpoint 1, OnOff cluster, OnOff attribute) and is kept current by the client from
/// <c>attribute_updated</c> events, so a reference held across time stays truthful.
/// </summary>
public sealed class MatterNode
{
    // The server writes dates as LOCAL time without an offset and with six fractional digits ("2026-12-27T14:03:05.123000");
    // System.Text.Json reads an offset-less string as local time, which is the right interpretation.
    // [JsonInclude]: System.Text.Json ignores a non-public setter without it, and these are internal so only MergeFrom writes them.
    [JsonPropertyName("node_id")] public long NodeId { get; init; }
    [JsonInclude, JsonPropertyName("date_commissioned")] public DateTimeOffset? DateCommissioned { get; internal set; }
    [JsonInclude, JsonPropertyName("last_interview")] public DateTimeOffset? LastInterview { get; internal set; }
    [JsonInclude, JsonPropertyName("interview_version")] public int InterviewVersion { get; internal set; }
    [JsonPropertyName("available")] public bool Available { get; set; }
    [JsonInclude, JsonPropertyName("is_bridge")] public bool IsBridge { get; internal set; }
    [JsonInclude, JsonPropertyName("matter_version")] public string? MatterVersion { get; internal set; }
    [JsonPropertyName("attributes")] public ConcurrentDictionary<string, JsonElement> Attributes { get; init; } = new();

    /// <summary>Takes a fresh snapshot of the same node into this object, so references callers hold stay valid. A snapshot is
    /// authoritative for everything it carries (it was taken after any event that preceded it in the stream).</summary>
    internal void MergeFrom(MatterNode fresh)
    {
        DateCommissioned = fresh.DateCommissioned;
        LastInterview = fresh.LastInterview;
        InterviewVersion = fresh.InterviewVersion;
        Available = fresh.Available;
        IsBridge = fresh.IsBridge;
        MatterVersion = fresh.MatterVersion;
        foreach (var key in Attributes.Keys)
            if (!fresh.Attributes.ContainsKey(key)) Attributes.TryRemove(key, out _);
        foreach (var (key, value) in fresh.Attributes)
            Attributes[key] = value;
    }

    public static string Path(int endpoint, int cluster, int attribute) =>
        string.Create(CultureInfo.InvariantCulture, $"{endpoint}/{cluster}/{attribute}");

    public bool TryGetAttribute(int endpoint, int cluster, int attribute, out JsonElement value) =>
        Attributes.TryGetValue(Path(endpoint, cluster, attribute), out value);

    public bool? GetBool(int endpoint, int cluster, int attribute) =>
        TryGetAttribute(endpoint, cluster, attribute, out var v) && v.ValueKind is JsonValueKind.True or JsonValueKind.False ? v.GetBoolean() : null;

    public string? GetString(int endpoint, int cluster, int attribute) =>
        TryGetAttribute(endpoint, cluster, attribute, out var v) && v.ValueKind == JsonValueKind.String ? v.GetString() : null;

    public long? GetInt64(int endpoint, int cluster, int attribute) =>
        TryGetAttribute(endpoint, cluster, attribute, out var v) && v.ValueKind == JsonValueKind.Number && v.TryGetInt64(out var n) ? n : null;

    /// <summary>Every endpoint id that has at least one attribute, ascending.</summary>
    public IReadOnlyList<int> Endpoints => Attributes.Keys.Select(EndpointOf).Where(e => e >= 0).Distinct().Order().ToList();

    /// <summary>Endpoints that carry the given cluster (any attribute of it present).</summary>
    public IReadOnlyList<int> EndpointsWithCluster(int clusterId) =>
        Attributes.Keys.Where(k => ClusterOf(k) == clusterId).Select(EndpointOf).Where(e => e >= 0).Distinct().Order().ToList();

    /// <summary>Device types declared by the Descriptor cluster on an endpoint (<c>ep/29/0</c>), or empty.</summary>
    public IReadOnlyList<int> DeviceTypes(int endpoint)
    {
        if (!TryGetAttribute(endpoint, Clusters.Descriptor, DescriptorAttributes.DeviceTypeList, out var list) || list.ValueKind != JsonValueKind.Array)
            return [];
        var types = new List<int>();
        foreach (var entry in list.EnumerateArray())
        {
            // Each entry is {"0": deviceType, "1": revision} (field ids) in the server's TLV-to-JSON rendering, or
            // {"deviceType": ..} in a friendlier one; accept both.
            if (entry.ValueKind == JsonValueKind.Object)
            {
                if (entry.TryGetProperty("deviceType", out var dt) && dt.TryGetInt32(out var a)) types.Add(a);
                else if (entry.TryGetProperty("0", out var dt0) && dt0.TryGetInt32(out var b)) types.Add(b);
            }
            else if (entry.ValueKind == JsonValueKind.Number && entry.TryGetInt32(out var c))
                types.Add(c);
        }
        return types;
    }

    public string? NodeLabel => GetString(0, Clusters.BasicInformation, BasicInformationAttributes.NodeLabel);
    public string? VendorName => GetString(0, Clusters.BasicInformation, BasicInformationAttributes.VendorName);
    public string? ProductName => GetString(0, Clusters.BasicInformation, BasicInformationAttributes.ProductName);
    public string? SerialNumber => GetString(0, Clusters.BasicInformation, BasicInformationAttributes.SerialNumber);

    internal void Apply(string path, JsonElement value) => Attributes[path] = value.Clone();

    internal static int EndpointOf(string path)
    {
        var slash = path.IndexOf('/');
        return slash > 0 && int.TryParse(path.AsSpan(0, slash), NumberStyles.None, CultureInfo.InvariantCulture, out var e) ? e : -1;
    }

    internal static int ClusterOf(string path)
    {
        var first = path.IndexOf('/');
        if (first < 0) return -1;
        var second = path.IndexOf('/', first + 1);
        if (second < 0) return -1;
        return int.TryParse(path.AsSpan(first + 1, second - first - 1), NumberStyles.None, CultureInfo.InvariantCulture, out var c) ? c : -1;
    }

    internal static int AttributeOf(string path)
    {
        var last = path.LastIndexOf('/');
        return last >= 0 && int.TryParse(path.AsSpan(last + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var a) ? a : -1;
    }
}

/// <summary>What <c>open_commissioning_window</c> returns: hand <see cref="SetupManualCode"/> or <see cref="SetupQrCode"/> to another ecosystem.</summary>
public sealed record CommissioningWindow
{
    [JsonPropertyName("setup_pin_code")] public long SetupPinCode { get; init; }
    [JsonPropertyName("setup_manual_code")] public string SetupManualCode { get; init; } = "";
    [JsonPropertyName("setup_qr_code")] public string SetupQrCode { get; init; } = "";
    [JsonPropertyName("discriminator")] public int Discriminator { get; init; }
    [JsonPropertyName("vendor_id")] public int VendorId { get; init; }
    [JsonPropertyName("product_id")] public int ProductId { get; init; }
    [JsonPropertyName("commissioning_timeout")] public int CommissioningTimeout { get; init; }
}

/// <summary>Filter kinds for <c>commission_on_network</c>.</summary>
public enum DiscoveryFilterType
{
    None = 0,
    ShortDiscriminator = 1,
    LongDiscriminator = 2,
    VendorId = 3,
    DeviceType = 4,
}

/// <summary>An <c>attribute_updated</c> event: the server pushes <c>[node_id, "ep/cluster/attr", value]</c>.</summary>
public sealed class AttributeUpdatedEventArgs(long nodeId, string path, JsonElement value) : EventArgs
{
    public long NodeId { get; } = nodeId;
    public string Path { get; } = path;
    public int Endpoint { get; } = MatterNode.EndpointOf(path);
    public int Cluster { get; } = MatterNode.ClusterOf(path);
    public int Attribute { get; } = MatterNode.AttributeOf(path);
    public JsonElement Value { get; } = value;
}

/// <summary>Any event frame, raw, for the ones without a typed surface yet (<c>node_event</c>, <c>server_info_updated</c>, ...).</summary>
public sealed class MatterEventArgs(string name, JsonElement data) : EventArgs
{
    public string Name { get; } = name;
    public JsonElement Data { get; } = data;
}

/// <summary>Well-known cluster ids (decimal, as the server's attribute paths use them).</summary>
public static class Clusters
{
    public const int Identify = 3;
    public const int Groups = 4;
    public const int OnOff = 6;
    public const int LevelControl = 8;
    public const int Descriptor = 29;
    public const int BasicInformation = 40;
    public const int ColorControl = 768;
}

public static class OnOffAttributes
{
    public const int OnOff = 0;
}

/// <summary>Command names the server accepts for the OnOff cluster (it checks them against its model; these are the spelled forms).</summary>
public static class OnOffCommands
{
    public const string On = "On";
    public const string Off = "Off";
    public const string Toggle = "Toggle";
}

public static class LevelControlAttributes
{
    public const int CurrentLevel = 0;
}

public static class DescriptorAttributes
{
    public const int DeviceTypeList = 0;
    public const int ServerList = 1;
    public const int PartsList = 3;
}

public static class BasicInformationAttributes
{
    public const int VendorName = 1;
    public const int VendorId = 2;
    public const int ProductName = 3;
    public const int ProductId = 4;
    public const int NodeLabel = 5;
    public const int SerialNumber = 15;
}

/// <summary>Matter device type ids worth recognising on a light tile.</summary>
public static class DeviceTypes
{
    public const int OnOffLight = 0x0100;
    public const int DimmableLight = 0x0101;
    public const int ColorTemperatureLight = 0x010C;
    public const int ExtendedColorLight = 0x010D;
    public const int OnOffPlugInUnit = 0x010A;
    public const int OnOffLightSwitch = 0x0103;
}
