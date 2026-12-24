#!/usr/bin/env python3
"""Allan variance measurement.

Hold the antenna and keep recording a constant load without interruption, to
measure the stability of the receiver and the spectrometer.
The opposite load is measured briefly before and after, for calibration.
Results can be analyzed by ``necst allan_analyze <record directory>``.

Examples
--------
Look at the blackbody for 60 minutes, saving 1024 channels over the full band

$ necst allan

Save only the velocity ranges to be observed, in the original resolution

$ necst allan --obs orion_kl.obs

Look at the sky at Az=180deg, El=60deg for 30 minutes

$ necst allan --load sky -t 30 --az 180 --el 60

"""

import argparse

from necst.procedures import AllanVariance

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Allan variance measurement")
    p.add_argument(
        "--load",
        choices=("hot", "sky"),
        default="hot",
        help="What to look at continuously. (default: hot)",
    )
    p.add_argument(
        "-t",
        "--time",
        type=float,
        default=60,
        help="Length of the continuous section in minutes. (default: 60)",
    )
    recording = p.add_mutually_exclusive_group()
    recording.add_argument(
        "-c",
        "--channel",
        type=int,
        help="Number of spectral channels, power of 2. (default: 1024)",
    )
    recording.add_argument(
        "--obs",
        help="Save only the velocity ranges defined by the recording setup of this "
        ".obs file. The antenna doesn't track the target.",
    )
    p.add_argument(
        "--settle",
        type=float,
        default=30,
        help="Wait time before the continuous section in seconds. (default: 30)",
    )
    p.add_argument(
        "--cal",
        type=float,
        default=10,
        help="Integration time of each calibration in seconds, 0 to skip. "
        "(default: 10)",
    )
    p.add_argument("--az", type=float, help="Azimuth in deg. (default: current)")
    p.add_argument("--el", type=float, help="Elevation in deg. (default: current)")
    args = p.parse_args()
    if (args.az is None) != (args.el is None):
        p.error("--az and --el must be specified together")

    obs = AllanVariance(
        load=args.load,
        integ_time=args.time * 60,
        settle=args.settle,
        cal=args.cal,
        az=args.az,
        el=args.el,
        ch=args.channel,
        obs_file=args.obs,
    )
    obs.execute()
