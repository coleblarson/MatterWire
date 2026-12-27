namespace MatterWire;

/// <summary>
/// The server answered a command with an error frame: <c>error_code</c> + <c>details</c>, and since schema 14 optionally the
/// Matter <c>status</c> / <c>cluster_status</c> the device returned and, on a commissioning failure, a <c>reason</c>
/// (not-discovered, passcode-mismatch, invalid-payload, attestation-rejected, timeout, other).
/// </summary>
public sealed class MatterServerException(string command, int errorCode, string details, int? status = null, int? clusterStatus = null, string? reason = null)
    : Exception($"{command}: {details} (error {errorCode}{(reason is null ? "" : ", " + reason)})")
{
    public string Command { get; } = command;
    public int ErrorCode { get; } = errorCode;
    public string Details { get; } = details;
    public int? Status { get; } = status;
    public int? ClusterStatus { get; } = clusterStatus;
    public string? Reason { get; } = reason;

    /// <summary>The server's documented error codes, for the ones a caller may want to switch on.</summary>
    public static class Codes
    {
        public const int InvalidArguments = 8;
        public const int IcdMultiAdmin = 100;
    }
}

/// <summary>The connection dropped (or was never made) while a command was outstanding.</summary>
public sealed class MatterServerDisconnectedException(string message, Exception? inner = null) : Exception(message, inner);
