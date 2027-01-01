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

    /// <summary>The server's documented error codes, for the ones a caller may want to switch on, plus the three an
    /// authenticated relay in front of the server (Shop-O-Matic's Hub) uses for refusals of its own. The server never sends
    /// the 200s; a relay that speaks the server's protocol and adds a login to it needs integer codes of its own, and these
    /// keep it out of the server's range (0-11 and 100-106 in matter-server 1.6).</summary>
    public static class Codes
    {
        public const int InvalidArguments = 8;
        public const int InvalidCommand = 9;
        public const int IcdMultiAdmin = 100;

        /// <summary>The relay knows the device but nobody is signed in on it; the client should drop its local session.</summary>
        public const int HubNotSignedIn = 200;

        /// <summary>The command is setup (commissioning, removal, credentials) and the signed-in person is a User.</summary>
        public const int HubNeedsAdministrator = 201;

        /// <summary>The device's enrolment was revoked; the relay closes the socket after this frame.</summary>
        public const int HubDeviceRevoked = 202;
    }
}

/// <summary>The connection dropped (or was never made) while a command was outstanding.</summary>
public sealed class MatterServerDisconnectedException(string message, Exception? inner = null) : Exception(message, inner);
