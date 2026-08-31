using Newtonsoft.Json.Linq;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Security.Cryptography;
using System.Text;

namespace TimberNet
{
    /// <summary>
    /// Defines the wire-level identity exchanged before a save is transferred.
    /// A protocol match is necessary but not sufficient: deterministic multiplayer
    /// also requires both peers to execute the exact same BeaverBuddies binaries.
    /// </summary>
    public static class ProtocolCompatibility
    {
        public const int ProtocolVersion = 2;
        public const string ClientHelloKind = "BeaverBuddies.ClientHello";
        public const string ServerHelloKind = "BeaverBuddies.ServerHello";
        public const string KindKey = "kind";
        public const string ProtocolKey = "protocol";
        public const string FingerprintKey = "buildFingerprint";
        public const int FingerprintLength = 64;
        public const string FailurePrefix =
            "BeaverBuddies compatibility handshake failed.";

        private static readonly Lazy<string> localBuildFingerprint =
            new Lazy<string>(ComputeLocalBuildFingerprint, true);

        /// <summary>
        /// A content identity for the loaded TimberNet and BeaverBuddies modules.
        /// Deterministic .NET builds derive module IDs from their inputs, so two
        /// separately compiled copies of identical sources produce the same value.
        /// </summary>
        public static string LocalBuildFingerprint => localBuildFingerprint.Value;

        public static string ResolveBuildFingerprint(string? suppliedFingerprint)
        {
            string fingerprint = suppliedFingerprint ?? LocalBuildFingerprint;
            ValidateFingerprint(fingerprint, "Local build fingerprint");
            return fingerprint.ToLowerInvariant();
        }

        /// <summary>
        /// Produces a deterministic SHA-256 identity from ordered application
        /// compatibility components. Each UTF-8 component is prefixed by its
        /// four-byte big-endian length, preventing ambiguous concatenations.
        /// Callers should include every input that changes deterministic behavior,
        /// such as module IDs, game version, platform, and tracing/debug mode.
        /// </summary>
        public static string ComputeBuildFingerprint(params string[] components)
        {
            if (components == null)
                throw new ArgumentNullException(nameof(components));
            if (components.Length == 0)
                throw new ArgumentException(
                    "At least one compatibility component is required.", nameof(components));

            using (SHA256 sha256 = SHA256.Create())
            using (var material = new MemoryStream())
            {
                foreach (string component in components)
                {
                    if (component == null)
                        throw new ArgumentException(
                            "Compatibility components cannot contain null.", nameof(components));
                    byte[] value = Encoding.UTF8.GetBytes(component);
                    byte[] length =
                    {
                        (byte)(value.Length >> 24),
                        (byte)(value.Length >> 16),
                        (byte)(value.Length >> 8),
                        (byte)value.Length,
                    };
                    material.Write(length, 0, length.Length);
                    material.Write(value, 0, value.Length);
                }

                material.Position = 0;
                byte[] digest = sha256.ComputeHash(material);
                return ToHex(digest);
            }
        }

        public static JObject CreateClientHello(string fingerprint) =>
            CreateHello(ClientHelloKind, fingerprint);

        public static JObject CreateServerHello(string fingerprint) =>
            CreateHello(ServerHelloKind, fingerprint);

        public static void ValidateClientHello(JObject message, string localFingerprint) =>
            ValidateHello(message, ClientHelloKind, localFingerprint, "client", "host");

        public static void ValidateServerHello(JObject message, string localFingerprint) =>
            ValidateHello(message, ServerHelloKind, localFingerprint, "host", "client");

        public static byte[] Encode(JObject message)
        {
            if (message == null)
                throw new ArgumentNullException(nameof(message));
            return CompressionUtils.Compress(
                message.ToString(Newtonsoft.Json.Formatting.None),
                TimberNetBase.MAX_HANDSHAKE_SIZE);
        }

        public static JObject Decode(byte[] payload)
        {
            if (payload == null)
                throw new ArgumentNullException(nameof(payload));
            string json = CompressionUtils.Decompress(
                payload, TimberNetBase.MAX_HANDSHAKE_SIZE);
            try
            {
                return JObject.Parse(json);
            }
            catch (Exception exception) when (
                exception is Newtonsoft.Json.JsonException ||
                exception is ArgumentException)
            {
                throw new InvalidDataException(
                    "Compatibility handshake is not valid JSON.", exception);
            }
        }

        public static string DescribeFingerprint(string fingerprint)
        {
            if (string.IsNullOrEmpty(fingerprint))
                return "unknown";
            return fingerprint.Substring(0, Math.Min(12, fingerprint.Length));
        }

        public static bool IsCompatibilityFailure(string? message) =>
            message != null && message.StartsWith(FailurePrefix,
                StringComparison.Ordinal);

        private static JObject CreateHello(string kind, string fingerprint)
        {
            string normalized = ResolveBuildFingerprint(fingerprint);
            return new JObject
            {
                [KindKey] = kind,
                [ProtocolKey] = ProtocolVersion,
                [FingerprintKey] = normalized,
            };
        }

        private static void ValidateHello(
            JObject message,
            string expectedKind,
            string localFingerprint,
            string remoteName,
            string localName)
        {
            if (message == null)
                throw new ArgumentNullException(nameof(message));

            // Handshake messages are deliberately closed-schema. Gameplay/event
            // fields here usually mean the peer is using the pre-handshake wire
            // format and must be rejected before its save can be loaded.
            List<JProperty> properties = message.Properties().ToList();
            if (properties.Count != 3 ||
                properties.Any(property =>
                    property.Name != KindKey &&
                    property.Name != ProtocolKey &&
                    property.Name != FingerprintKey))
            {
                throw new InvalidDataException(
                    "Compatibility handshake contains missing or unexpected fields.");
            }

            JToken? kindToken = message[KindKey];
            if (kindToken?.Type != JTokenType.String ||
                !string.Equals(kindToken.Value<string>(), expectedKind,
                    StringComparison.Ordinal))
            {
                throw new InvalidDataException(
                    $"Expected {expectedKind} before any map or gameplay data.");
            }

            JToken? protocolToken = message[ProtocolKey];
            if (protocolToken?.Type != JTokenType.Integer)
                throw new InvalidDataException("Handshake protocol version must be an integer.");
            long remoteProtocol = protocolToken.Value<long>();
            if (remoteProtocol != ProtocolVersion)
            {
                throw new InvalidDataException(
                    $"Incompatible BeaverBuddies protocol: {remoteName} uses " +
                    $"version {remoteProtocol}, but {localName} uses version " +
                    $"{ProtocolVersion}. Install the exact same mod package on both computers.");
            }

            JToken? fingerprintToken = message[FingerprintKey];
            if (fingerprintToken?.Type != JTokenType.String)
                throw new InvalidDataException("Handshake build fingerprint must be a string.");
            string? remoteFingerprint = fingerprintToken.Value<string>();
            ValidateFingerprint(remoteFingerprint, "Remote build fingerprint");
            string normalizedLocal = ResolveBuildFingerprint(localFingerprint);
            if (!string.Equals(remoteFingerprint, normalizedLocal,
                StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidDataException(
                    $"Incompatible BeaverBuddies build: {remoteName} is " +
                    $"{DescribeFingerprint(remoteFingerprint!)}, but {localName} is " +
                    $"{DescribeFingerprint(normalizedLocal)}. Install the exact same " +
                    "mod package and use the same deterministic multiplayer settings " +
                    "on both computers.");
            }
        }

        private static void ValidateFingerprint(string? fingerprint, string description)
        {
            if (fingerprint == null || fingerprint.Length != FingerprintLength ||
                fingerprint.Any(character =>
                    !((character >= '0' && character <= '9') ||
                      (character >= 'a' && character <= 'f') ||
                      (character >= 'A' && character <= 'F'))))
            {
                throw new InvalidDataException(
                    $"{description} must contain exactly {FingerprintLength} hexadecimal characters.");
            }
        }

        private static string ComputeLocalBuildFingerprint()
        {
            var moduleIdentities = new List<string>();
            foreach (Assembly assembly in AppDomain.CurrentDomain.GetAssemblies())
            {
                AssemblyName name = assembly.GetName();
                if (!string.Equals(name.Name, "TimberNet", StringComparison.Ordinal) &&
                    !string.Equals(name.Name, "BeaverBuddies", StringComparison.Ordinal))
                {
                    continue;
                }

                moduleIdentities.Add(
                    $"{name.Name}|{name.Version}|{assembly.ManifestModule.ModuleVersionId:D}");
            }

            if (!moduleIdentities.Any(identity =>
                identity.StartsWith("TimberNet|", StringComparison.Ordinal)))
            {
                throw new InvalidOperationException(
                    "Could not determine the loaded TimberNet build identity.");
            }

            return ComputeBuildFingerprint(
                new[] { $"protocol:{ProtocolVersion}" }.Concat(
                    moduleIdentities.OrderBy(value => value, StringComparer.Ordinal)).ToArray());
        }

        private static string ToHex(byte[] digest)
        {
            var result = new StringBuilder(digest.Length * 2);
            foreach (byte value in digest)
                result.Append(value.ToString("x2"));
            return result.ToString();
        }
    }
}
