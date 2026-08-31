//# define NO_SMOOTH_ANIMATION

using System;
using BeaverBuddies.IO;
using HarmonyLib;
using Timberborn.CharacterMovementSystem;
using Timberborn.EntitySystem;
using Timberborn.WaterSystem;
using UnityEngine;

namespace BeaverBuddies.Fixes
{
#if !NO_SMOOTH_ANIMATION
    [ManualMethodOverwrite]
    /*
4/19/2025
private void Update(float deltaTime)
{
    _animatedPathFollower.Update(Time.time);
    if (!_animatedPathFollower.Stopped)
    {
        UpdateTransform(deltaTime);
        UpdateAnimationSpeed();
        UpdateGroupId();
    }

    NotifyAnimationUpdated();
    UpdateRotation();
}
     */
    [HarmonyPatch(typeof(MovementAnimator), nameof(MovementAnimator.Update), typeof(float))]
    public class AnimatedPathFollowerUpdatePathcer
    {
        // Time.time is not monotonic here. TimeTimePatcher swaps between the
        // tick-derived clock and the real clock whenever EventIO is set or
        // reset, and the tick-derived clock restarts at zero on every load. So
        // a disconnect and reconnect moves Time.time by minutes, in both
        // directions. AnimatedPathFollower interpolates against that clock, and
        // a backwards jump puts the model far before its path. The position
        // then lands off the map, SwimmingAnimator reads the water map out of
        // bounds, and an IndexOutOfRangeException kills the game.
        //
        // The in-session clock cannot be made monotonic, because peers desync
        // unless it stays exactly ticks * fixedDeltaTime. So stop the follower
        // across the jump instead of interpolating over it. The window covers
        // more than one frame because followers update in an arbitrary order,
        // and the ones that ran before the jump was seen must also stop.
        private const int StaleFramesAfterClockReset = 2;
        private static float lastClock = float.NegativeInfinity;
        // Counts up to a frame number, never down from a sentinel. Subtracting
        // a sentinel of int.MinValue from Time.frameCount overflows and wraps
        // negative, which reported a reset on every frame and left every
        // character stepping once per tick instead of moving smoothly.
        private static int staleUntilFrame = -1;
        private static bool reportedAnimationFailure;

        private static bool ClockWentBackwards(float clock)
        {
            if (clock < lastClock)
            {
                staleUntilFrame = Time.frameCount + StaleFramesAfterClockReset;
            }
            lastClock = clock;
            return Time.frameCount < staleUntilFrame;
        }

        static bool Prefix(MovementAnimator __instance, float deltaTime)
        {
            if (EventIO.IsNull)
            {
                // Still track the clock, so the jump back into a session is seen.
                ClockWentBackwards(Time.time);
                return true;
            }
            var tickProgressService = SingletonManager.GetSingleton<TickProgressService>();
            if (tickProgressService == null) return true;

            if (ClockWentBackwards(Time.time))
            {
                // The path corners belong to the previous clock. Hold position
                // until the session gives this character a new path.
                __instance._animatedPathFollower.Stop();
                return false;
            }

            //Vector3 position = Vector3.zero;

            float time = Time.time;
            EntityComponent entity = __instance.GetComponent<EntityComponent>();
            if (entity != null)
            {
                // For the movement animation, use interpolated time based on
                // how many buckets we've ticked (i.e. how close to the next
                // time update).
                time = tickProgressService.TimeAtLastTick(entity) +
                    Time.fixedDeltaTime *
                    tickProgressService.PercentTicked(entity);

                //if (entity.EntityId.ToString() == "00355d1d-36fd-f115-9c90-6a54dda73a85")
                //{
                //    Plugin.Log($"{entity.EntityId} (${entity.GetComponentFast<Character>().FirstName}) :\n" +
                //        $"index: {tickProgressService.GetEntityBucketIndex(entity)}\n" +
                //        $"nextTick: {tickProgressService.TickableBucketService._nextTickedBucketIndex}\n" +
                //        $"ticked: {tickProgressService.HasTicked(entity)}\n" +
                //        $"last: {tickProgressService.TimeAtLastTick(entity)}\n" +
                //        $"perc: {tickProgressService.PercentTicked(entity)}\n" +
                //        $"time: {Time.time} -> {time}");
                //    position = __instance._animatedPathFollower.CurrentPosition;
                //}
            }
            else
            {
                Plugin.LogWarning("missing entity component!");
            }

            // Use the interpolated time
            __instance._animatedPathFollower.Update(time);

            // Otherwise, update as usual
            if (!__instance._animatedPathFollower.Stopped)
            {
                __instance.UpdateTransform(deltaTime);
                __instance.UpdateAnimationSpeed();
                __instance.UpdateGroupId();
            }
            // A cosmetic animation callback must never end the game. Timberborn's
            // SwimmingAnimator reads the water map here, and mods that change
            // navigation let characters reach coordinates it does not cover.
            try
            {
                __instance.NotifyAnimationUpdated();
            }
            catch (Exception exception)
            {
                if (!reportedAnimationFailure)
                {
                    reportedAnimationFailure = true;
                    Plugin.LogError(
                        "An animation observer failed; the character model may " +
                        $"look wrong, but the game continues: {exception}");
                }
            }
            __instance.UpdateRotation();

            //if (position != Vector3.zero)
            //{
            //    Plugin.Log($"pos: {position} -> {__instance._animatedPathFollower.CurrentPosition}");
            //    Vector3 dir = __instance._animatedPathFollower.CurrentPosition - position;
            //    Plugin.Log($"XDir: {Mathf.Sign(dir.x)}, ZDir: {Mathf.Sign(dir.z)}");
            //}

            // We've replaced the original method, so skip it
            return false;
        }
    }
#endif
}
