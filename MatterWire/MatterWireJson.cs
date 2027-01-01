using System.Text.Json.Serialization;

namespace MatterWire;

/// <summary>
/// Compile-time serializer metadata for the server's frames. MatterWire rides inside phone apps built with Mono's full AOT
/// (iOS), where reflection-based System.Text.Json meets generic instantiations it cannot create at run time (a
/// <c>ConcurrentDictionary&lt;string, JsonElement&gt;</c>, a <c>DateTimeOffset?</c>) and fails at the first deserialize; a
/// generated context has no such step, and the trim and AOT analyzers on this project keep it that way. Commands are built as
/// <see cref="System.Text.Json.Nodes.JsonObject"/>s for the same reason: an anonymous type is exactly what no context can
/// describe. The options match what the server sends: snake_case names are spelled out per property, numbers may arrive as
/// strings, nulls are not written.
/// </summary>
[JsonSourceGenerationOptions(
    PropertyNameCaseInsensitive = true,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    NumberHandling = JsonNumberHandling.AllowReadingFromString)]
[JsonSerializable(typeof(ServerInfo))]
[JsonSerializable(typeof(MatterNode))]
[JsonSerializable(typeof(CommissioningWindow))]
internal partial class MatterWireJson : JsonSerializerContext;
