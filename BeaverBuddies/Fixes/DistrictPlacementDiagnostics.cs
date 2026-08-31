using HarmonyLib;
using System;
using System.Collections.Generic;
using System.Reflection;
using System.Text;
using Timberborn.BaseComponentSystem;
using Timberborn.BlockSystem;
using Timberborn.Coordinates;
using UnityEngine;

namespace BeaverBuddies.Fixes
{
    /// <summary>
    /// Temporary diagnostics for the district-conflict crash
    /// (DistrictMap.AssignDistrictToRoadMap: "District ... conflicts with district ...").
    ///
    /// Placing a plain path between two districts is rejected in single player by
    /// DistrictPreviewsValidator, but went through in co-op and crashed both peers
    /// deterministically a moment later. Two things are unexplained:
    ///   1. why the placing player's tool validation allowed the click, and
    ///   2. whether the replay path's single-object validity check even consults
    ///      the district validator.
    /// These hooks answer both by recording what each validator actually returns,
    /// on the tool path and on the replay path. Purely observational: no verdict
    /// is changed, so gameplay behaviour is identical with this compiled in.
    /// </summary>
    public static class DistrictPlacementDiagnostics
    {
        private const string Tag = "[DistrictDiag]";

        // The tool re-validates its previews every frame while a placement tool is
        // active. Only transitions are logged, or the volume would bury the log.
        private static string lastToolVerdict;

        /// <summary>
        /// Runs every registered validator against a preview and reports each
        /// verdict individually. The aggregate IsValid() only says yes or no; we
        /// need to know which validator spoke, and whether the district one ran
        /// at all.
        /// </summary>
        public static void LogValidatorVerdicts(
            string context,
            BlockObjectValidationService validationService,
            BlockObject blockObject)
        {
            if (validationService == null || blockObject == null)
            {
                Plugin.Log($"{Tag} {context}: no validation service or block object");
                return;
            }

            var report = new StringBuilder();
            report.Append($"{Tag} {context} at {Describe(blockObject)}: ");

            var validators = validationService._blockObjectValidators;
            if (validators == null || validators.Length == 0)
            {
                report.Append("NO VALIDATORS REGISTERED");
                Plugin.LogWarning(report.ToString());
                return;
            }

            bool sawDistrictValidator = false;
            var rejections = new List<string>();
            foreach (IBlockObjectValidator validator in validators)
            {
                string name = validator?.GetType().Name ?? "<null>";
                if (name.IndexOf("District", StringComparison.OrdinalIgnoreCase) >= 0)
                    sawDistrictValidator = true;

                bool valid;
                string error = null;
                try
                {
                    valid = validator.IsValid(blockObject, out error);
                }
                catch (Exception exception)
                {
                    rejections.Add($"{name}=THREW({exception.GetType().Name}: {exception.Message})");
                    continue;
                }
                if (!valid)
                    rejections.Add($"{name}=INVALID({error ?? "no message"})");
            }

            report.Append($"{validators.Length} validator(s), ");
            report.Append(sawDistrictValidator
                ? "district validator PRESENT, "
                : "district validator ABSENT, ");
            report.Append(rejections.Count == 0
                ? "all passed"
                : "rejected by " + string.Join("; ", rejections));
            Plugin.Log(report.ToString());
        }

        private static string Describe(BlockObject blockObject)
        {
            try
            {
                Vector3Int c = blockObject.Coordinates;
                return $"({c.x}, {c.y}, {c.z})";
            }
            catch
            {
                return "<unknown coordinates>";
            }
        }

        /// <summary>
        /// Hooks the tool path: the check that should have stopped the click but
        /// did not, so its verdict is the single most useful thing to capture.
        ///
        /// Applied manually rather than by attribute. AreValid is overloaded, and
        /// if attribute-based resolution failed to pick an overload, PatchAll
        /// would throw and take the whole mod down with it. A diagnostic must not
        /// be able to do that, so resolution failure degrades to a warning.
        /// </summary>
        public static void Install(Harmony harmony)
        {
            try
            {
                MethodInfo target = AccessTools.Method(
                    typeof(BlockObjectValidationService),
                    nameof(BlockObjectValidationService.AreValid),
                    new[] { typeof(IReadOnlyList<BaseComponent>), typeof(string).MakeByRefType() });
                if (target == null)
                {
                    Plugin.LogWarning(
                        $"{Tag} could not resolve BlockObjectValidationService.AreValid; " +
                        "tool-side validation will not be logged");
                    return;
                }

                MethodInfo postfix = AccessTools.Method(
                    typeof(DistrictPlacementDiagnostics), nameof(AreValidPostfix));
                harmony.Patch(target, postfix: new HarmonyMethod(postfix));
                Plugin.Log($"{Tag} tool-side validation logging installed");
            }
            catch (Exception exception)
            {
                Plugin.LogWarning($"{Tag} could not install tool-side logging: {exception.Message}");
            }
        }

        static void AreValidPostfix(
            IReadOnlyList<BaseComponent> previews, string errorMessage, bool __result)
        {
            int count = previews?.Count ?? 0;
            string verdict = $"{count} preview(s) -> {(__result ? "VALID" : "INVALID")}" +
                (string.IsNullOrEmpty(errorMessage) ? "" : $" ({errorMessage})");
            // Only a change in outcome is interesting; the tool calls this on
            // every frame that a preview is on screen.
            if (verdict == lastToolVerdict)
                return;
            lastToolVerdict = verdict;
            Plugin.Log($"{Tag} tool AreValid: {verdict}");
        }
    }
}
