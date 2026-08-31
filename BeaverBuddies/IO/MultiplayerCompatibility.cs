using System;
using System.Globalization;
using Timberborn.Versioning;
using TimberNet;

namespace BeaverBuddies.IO
{
    /// <summary>
    /// Captures every local input that can change deterministic multiplayer
    /// behavior. The value is exchanged before a save is transferred, so an
    /// incompatible peer is rejected before either machine mutates game state.
    /// </summary>
    internal static class MultiplayerCompatibility
    {
        public static string CreateBuildFingerprint()
        {
            return ProtocolCompatibility.ComputeBuildFingerprint(
                $"mod-id:{Plugin.ID}",
                $"mod-version:{Plugin.Version}",
                $"beaverbuddies-mvid:{typeof(Plugin).Assembly.ManifestModule.ModuleVersionId:N}",
                $"timbernet-mvid:{typeof(TimberNetBase).Assembly.ManifestModule.ModuleVersionId:N}",
                $"game-version:{GameVersions.CurrentVersion}",
                $"game-version-mvid:{typeof(GameVersions).Assembly.ManifestModule.ModuleVersionId:N}",
                $"debug-tracing:{Settings.Debug}",
                $"pause-reduction:{Settings.PauseReductionSetting}",
                $"platform:{Environment.OSVersion.Platform}",
                $"pointer-size:{IntPtr.Size}",
                $"culture:{CultureInfo.CurrentCulture.Name}");
        }
    }
}
