using System.Text.RegularExpressions;

namespace MatterWire;

/// <summary>
/// The one place MatterWire says which server it was written against, checked on every connect so drift shows up as a
/// sentence in a status line instead of a mystery later. matterjs-server numbers its WebSocket API with a schema version
/// (reported in <c>server_info</c> as <c>schema_version</c>, with <c>min_supported_schema_version</c> for the oldest client it
/// still serves). Bumps have all been backward compatible so far and the minimum has stayed at 11 since the changelog began;
/// stable releases land roughly monthly, nightlies daily; the Matter specification itself ships two minor versions a year.
/// Bump <see cref="WrittenFor"/> (and the README) after reading the server's schema changelog for the new version.
/// </summary>
public static class SchemaCompatibility
{
    /// <summary>The schema MatterWire was written and tested against (matterjs-server 1.6.x, December 2026).</summary>
    public const int WrittenFor = 15;

    /// <summary>The oldest schema at which every feature MatterWire uses exists: 14 added <c>status</c> / <c>cluster_status</c> /
    /// <c>reason</c> on error frames and <c>discovery_timeout_s</c>. Older servers still work, with poorer error detail.</summary>
    public const int FullFeaturesFrom = 14;

    /// <summary>Below this the command shapes predate the documented API; MatterWire does not try.</summary>
    public const int Minimum = 11;

    /// <summary>The matter-server package version the library was last run against; the start script compares the installed one.</summary>
    public const string TestedWithServer = "1.6.2";

    public static SchemaCheck Check(ServerInfo info)
    {
        if (info.MinSupportedSchemaVersion > WrittenFor)
            return new SchemaCheck(SchemaCompatibilityLevel.Incompatible,
                $"The server no longer accepts schema {WrittenFor} (its minimum is {info.MinSupportedSchemaVersion}); update MatterWire.");
        if (info.SchemaVersion < Minimum)
            return new SchemaCheck(SchemaCompatibilityLevel.Incompatible,
                $"The server speaks schema {info.SchemaVersion}; MatterWire needs {Minimum} or newer. Update matterjs-server.");
        if (info.SchemaVersion < FullFeaturesFrom)
            return new SchemaCheck(SchemaCompatibilityLevel.Older,
                $"The server speaks schema {info.SchemaVersion}; error details (status, reason) arrive from {FullFeaturesFrom}. Consider updating matterjs-server.");
        if (info.SchemaVersion > WrittenFor)
            return new SchemaCheck(SchemaCompatibilityLevel.Newer,
                $"The server speaks schema {info.SchemaVersion}; MatterWire was written for {WrittenFor}. It should work (bumps have been backward compatible); check the server's schema changelog and update MatterWire.");
        return new SchemaCheck(SchemaCompatibilityLevel.Ok, $"Schema {info.SchemaVersion}, as written for.");
    }
}

public enum SchemaCompatibilityLevel
{
    /// <summary>The schema MatterWire was written for.</summary>
    Ok,
    /// <summary>A newer server; expected to work, worth a look at the changelog.</summary>
    Newer,
    /// <summary>An older server that lacks some error detail; works.</summary>
    Older,
    /// <summary>Do not proceed: the two sides do not share a schema.</summary>
    Incompatible,
}

public sealed record SchemaCheck(SchemaCompatibilityLevel Level, string Message)
{
    public bool IsUsable => Level != SchemaCompatibilityLevel.Incompatible;
    public bool IsWarning => Level is SchemaCompatibilityLevel.Newer or SchemaCompatibilityLevel.Older;
}

/// <summary>The two versions packed into <c>server_info.sdk_version</c>, e.g. <c>"matter-server/1.6.2 (matter.js/0.18.2)"</c>.</summary>
public sealed record ServerVersions(string? Server, string? MatterJs)
{
    private static readonly Regex Pattern = new(@"matter-server/(?<server>[^\s()]+)(?:\s*\(matter\.js/(?<js>[^\s()]+)\))?", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant);

    public static ServerVersions Parse(string? sdkVersion)
    {
        if (string.IsNullOrWhiteSpace(sdkVersion))
            return new ServerVersions(null, null);
        var m = Pattern.Match(sdkVersion);
        if (!m.Success)
            return new ServerVersions(sdkVersion.Trim(), null);
        return new ServerVersions(m.Groups["server"].Value, m.Groups["js"].Success ? m.Groups["js"].Value : null);
    }

    /// <summary>True when the server's major.minor matches what MatterWire was tested with (patch releases are routine).</summary>
    public bool IsTestedLine =>
        Server is not null && MajorMinor(Server) == MajorMinor(SchemaCompatibility.TestedWithServer);

    private static string MajorMinor(string v)
    {
        var parts = v.Split('-')[0].Split('.');
        return parts.Length >= 2 ? $"{parts[0]}.{parts[1]}" : v;
    }
}
