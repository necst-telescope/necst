__all__ = ["namespace", "topic", "qos", "service"]

from neclib import config, get_logger
from rclpy.duration import Duration
from rclpy.node import Node
from rclpy.qos import (
    DurabilityPolicy,
    HistoryPolicy,
    LivelinessPolicy,
    QoSProfile,
    ReliabilityPolicy,
)

logger = get_logger(__name__)


class namespace:
    root: str = f"/necst/{config.observatory}"

    ctrl: str = f"{root}/ctrl"
    antenna: str = f"{ctrl}/antenna"
    calib: str = f"{ctrl}/calib"
    mirror: str = f"{ctrl}/mirror"
    dome: str = f"{ctrl}/dome"
    membrane: str = f"{ctrl}/membrane"
    drive: str = f"{ctrl}/drive"

    core: str = f"{root}/core"
    auth: str = f"{core}/auth"
    alert: str = f"{core}/alert"

    rx: str = f"{root}/rx"

    weather: str = f"{root}/weather"
    data: str = f"{root}/data"


class qos:
    __default = {
        "deadline": Duration(nanoseconds=int(1e7)),
        "history": HistoryPolicy.KEEP_LAST,
        "lifespan": Duration(),  # Default value.
        "liveliness": LivelinessPolicy.SYSTEM_DEFAULT,
        "liveliness_lease_duration": Duration(),  # Default value.
    }
    __reliable = {"depth": 100, "reliability": ReliabilityPolicy.RELIABLE}
    __realtime = {"depth": 1, "reliability": ReliabilityPolicy.BEST_EFFORT}
    __latch = {"durability": DurabilityPolicy.TRANSIENT_LOCAL}
    __nolatch = {"durability": DurabilityPolicy.VOLATILE}

    __lowest = {
        "deadline": Duration(),  # Default value.
        "history": HistoryPolicy.KEEP_LAST,
        "lifespan": Duration(),  # Default value.
        "liveliness": LivelinessPolicy.AUTOMATIC,
        "liveliness_lease_duration": Duration(),  # Default value.
        "reliability": ReliabilityPolicy.BEST_EFFORT,
        "durability": DurabilityPolicy.VOLATILE,
    }

    reliable = QoSProfile(**__default, **__reliable, **__nolatch)
    realtime = QoSProfile(**__default, **__realtime, **__nolatch)
    reliable_latched = QoSProfile(**__default, **__reliable, **__latch)
    realtime_latched = QoSProfile(**__default, **__realtime, **__latch)
    lowest = QoSProfile(depth=10, **__lowest)

    @classmethod
    def adaptive(cls, topicname: str, node: Node) -> QoSProfile:
        """Automatically choose suitable QoS policy to subscribe to the topic."""
        topic_info = node.get_publishers_info_by_topic(topicname)
        if not topic_info:
            topic_info = node.get_subscriptions_info_by_topic(topicname)
        if not topic_info:
            return cls.lowest

        qos_info = list(map(lambda t: t.qos_profile, topic_info))

        reliability = (
            ReliabilityPolicy.RELIABLE
            if all(q.reliability == ReliabilityPolicy.RELIABLE for q in qos_info)
            else ReliabilityPolicy.BEST_EFFORT
        )
        durability = (
            DurabilityPolicy.TRANSIENT_LOCAL
            if all(q.durability == DurabilityPolicy.TRANSIENT_LOCAL for q in qos_info)
            else DurabilityPolicy.VOLATILE
        )
        deadline = max(qos_info, key=lambda q: q.deadline.nanoseconds).deadline
        liveliness = (
            LivelinessPolicy.MANUAL_BY_TOPIC
            if all(q.liveliness == LivelinessPolicy.MANUAL_BY_TOPIC for q in qos_info)
            else LivelinessPolicy.AUTOMATIC
        )
        lease_duration = max(
            qos_info, key=lambda q: q.liveliness_lease_duration.nanoseconds
        ).liveliness_lease_duration

        logger.debug(
            f"QoS profile for topic {topicname!r}:\n\treliability={reliability}\n"
            f"\tdurability={durability}\n\tdeadline={deadline}\n\tliveliness={liveliness}\n"
            f"\tlease_duration={lease_duration}\n\thistory=KEEP_LAST (default)\n\tdepth=10"
        )

        return QoSProfile(
            reliability=reliability,
            durability=durability,
            deadline=deadline,
            liveliness=liveliness,
            liveliness_lease_duration=lease_duration,
            history=HistoryPolicy.KEEP_LAST,
            depth=10,
        )


class topic:
    from std_msgs.msg import String

    from necst_msgs.msg import (
        AlertMsg,
        AntennaAzUnwrapStatus,
        AntennaCommandQueueStatus,
        AntennaPointingStatus,
        AntennaSectionStatus,
        Binning,
        Boolean,
        CalcLog,
        ChopperMsg,
        Clock,
        ControlStatus,
        CoordMsg,
        DeviceReading,
        DomeCommand,
        DomeLimit,
        DomeOC,
        DomeStatus,
        DriveMsg,
        HEMTBias,
        LocalAttenuatorMsg,
        LocalSignal,
        MembraneMsg,
        MirrorMsg,
        ObservingMode,
        PIDMsg,
        RecordMsg,
        Sampling,
        SISBias,
        Spectral,
        SpectrometerStatus,
        TimedAzElFloat64,
        TimedAzElInt64,
        TimeOnly,
        TPModeMsg,
        TrackingStatus,
        WeatherMsg,
    )

    from .utils import Topic

    # raw_coord = Topic(CoordCmdMsg, "raw_coord", qos.reliable, namespace.antenna)
    antenna_encoder = Topic(CoordMsg, "encoder", qos.realtime, namespace.antenna)
    antenna_az_unwrap_status = Topic(
        AntennaAzUnwrapStatus, "az_unwrap_status", qos.realtime, namespace.antenna
    )
    antenna_speed_cmd = Topic(
        TimedAzElFloat64, "speed", qos.realtime, namespace.antenna
    )
    antenna_remote_status = Topic(
        String, "remote_status", qos.reliable_latched, namespace.antenna
    )
    altaz_cmd = Topic(CoordMsg, "altaz", qos.realtime, namespace.antenna)
    drive_range_alert_az = Topic(
        AlertMsg, "antenna_drive_range/az", qos.reliable_latched, namespace.alert
    )
    drive_range_alert_el = Topic(
        AlertMsg, "antenna_drive_range/el", qos.reliable_latched, namespace.alert
    )
    drive_speed_alert_az = Topic(
        AlertMsg, "antenna_speed/az", qos.reliable_latched, namespace.alert
    )
    drive_speed_alert_el = Topic(
        AlertMsg, "antenna_speed/el", qos.reliable_latched, namespace.alert
    )
    manual_stop_alert = Topic(
        AlertMsg, "manual_stop", qos.reliable_latched, namespace.alert
    )
    weather = Topic(WeatherMsg, "ambient", qos.realtime, namespace.weather, True)
    antenna_motor_speed = Topic(
        TimedAzElFloat64, "actual_speed", qos.realtime, namespace.antenna
    )
    antenna_motor_step = Topic(
        TimedAzElInt64, "actual_step", qos.realtime, namespace.antenna
    )
    antenna_control_status = Topic(
        ControlStatus, "controlled", qos.reliable, namespace.antenna
    )
    antenna_section_status = Topic(
        AntennaSectionStatus, "section_status", qos.realtime, namespace.antenna
    )
    antenna_command_queue_status = Topic(
        AntennaCommandQueueStatus,
        "command_queue_status",
        qos.realtime,
        namespace.antenna,
    )
    pid_param = Topic(PIDMsg, "pid_param", qos.reliable, namespace.antenna)
    chopper_cmd = Topic(ChopperMsg, "chopper_cmd", qos.reliable, namespace.calib)
    chopper_status = Topic(
        ChopperMsg, "chopper_status", qos.reliable, namespace.calib
    )  # Set to reliable, because of low data acquisition frequency.
    mirror_m2_cmd = Topic(MirrorMsg, "mirror_m2_cmd", qos.reliable, namespace.mirror)
    mirror_m2_status = Topic(
        MirrorMsg, "mirror_m2_status", qos.reliable, namespace.mirror
    )
    mirror_m4_cmd = Topic(MirrorMsg, "mirror_m4_cmd", qos.reliable, namespace.mirror)
    mirror_m4_status = Topic(
        MirrorMsg, "mirror_m4_status", qos.reliable, namespace.mirror
    )
    membrane_cmd = Topic(MembraneMsg, "membrane_cmd", qos.reliable, namespace.membrane)
    membrane_status = Topic(
        MembraneMsg, "membrane_status", qos.reliable, namespace.membrane
    )
    drive_cmd = Topic(DriveMsg, "drive_cmd", qos.reliable, namespace.drive)
    drive_status = Topic(DriveMsg, "drive_status", qos.reliable, namespace.drive)
    quick_spectra = Topic(Spectral, "quick_spectra", qos.realtime, namespace.rx, True)
    spectra_meta = Topic(Spectral, "spectra_meta", qos.reliable, namespace.rx)
    qlook_meta = Topic(Spectral, "qlook_meta", qos.reliable, namespace.rx)
    sis_bias = Topic(SISBias, "sis_bias", qos.realtime, namespace.rx, True)
    sis_bias_cmd = Topic(SISBias, "sis_bias_cmd", qos.reliable, namespace.rx)
    hemt_bias = Topic(HEMTBias, "hemt_bias", qos.realtime, namespace.rx, True)
    lo_signal_cmd = Topic(LocalSignal, "lo_signal_cmd", qos.reliable, namespace.rx)
    lo_signal = Topic(LocalSignal, "lo_signal", qos.realtime, namespace.rx, True)
    clock = Topic(Clock, "clock", qos.realtime, namespace.root)
    thermometer = Topic(DeviceReading, "thermometer", qos.realtime, namespace.rx, True)
    analog_logger = Topic(
        DeviceReading, "analog_logger", qos.realtime, namespace.rx, True
    )
    attenuator = Topic(DeviceReading, "attenuator", qos.realtime, namespace.rx, True)
    attenuator_cmd = Topic(DeviceReading, "attenuator_cmd", qos.reliable, namespace.rx)
    local_attenuator = Topic(
        LocalAttenuatorMsg, "local_attenuator", qos.realtime, namespace.rx, True
    )
    local_attenuator_cmd = Topic(
        LocalAttenuatorMsg, "local_attenuator_cmd", qos.reliable, namespace.rx
    )
    antenna_tracking = Topic(
        TrackingStatus, "tracking_status", qos.realtime, namespace.antenna
    )
    antenna_pointing_status = Topic(
        AntennaPointingStatus, "pointing_status", qos.realtime, namespace.antenna
    )
    antenna_cmd_transition = Topic(
        Boolean, "cmd_trans", qos.reliable, namespace.antenna
    )
    dome_tracking = Topic(TrackingStatus, "dome_tracking", qos.realtime, namespace.dome)
    dome_sync_error = Topic(
        TrackingStatus, "dome_sync_error", qos.realtime, namespace.dome
    )
    spectra_rec = Topic(Sampling, "spectra_record", qos.reliable, namespace.rx)
    obsmode = Topic(ObservingMode, "observing_mode", qos.realtime, namespace.core)
    observation_progress = Topic(
        String, "observation_progress", qos.reliable_latched, namespace.core
    )
    # Volatile on purpose: an old abort request must not abort a future observation.
    observation_abort = Topic(String, "observation_abort", qos.reliable, namespace.core)
    channel_binning = Topic(Binning, "channel_binning", qos.reliable, namespace.rx)
    pid_log = Topic(CalcLog, "pid_log", qos.realtime, namespace.antenna)
    powermeter = Topic(DeviceReading, "powermeter", qos.realtime, namespace.rx, True)
    vacuum_gauge = Topic(
        DeviceReading, "vacuum_gauge", qos.realtime, namespace.rx, True
    )
    dome_encoder = Topic(
        CoordMsg,
        "dome_encoder",
        qos.realtime,
        namespace.dome,
    )
    dome_speed_cmd = Topic(DomeCommand, "dome_speed", qos.realtime, namespace.dome)
    dome_altaz_cmd = Topic(CoordMsg, "dome_altaz", qos.realtime, namespace.dome)
    dome_motor_speed = Topic(
        TimedAzElFloat64, "dome_actual_speed", qos.realtime, namespace.dome
    )
    dome_motor_step = Topic(
        TimedAzElInt64, "dome_actual_step", qos.realtime, namespace.dome
    )
    dome_status = Topic(DomeOC, "dome_status", qos.reliable, namespace.dome)
    manual_stop_dome_alert = Topic(
        AlertMsg, "manual_stop", qos.reliable_latched, namespace.alert
    )
    dome_control_status = Topic(
        ControlStatus, "dome_controlled", qos.reliable, namespace.dome
    )
    dome_oc = Topic(DomeOC, "dome_oc", qos.reliable, namespace.dome)
    dome_limit_cmd = Topic(DomeLimit, "dome_limit_cmd", qos.reliable, namespace.dome)
    dome_limit = Topic(DomeLimit, "dome_limit", qos.realtime, namespace.dome)
    record_cmd = Topic(RecordMsg, "record_cmd", qos.reliable, namespace.core)
    record_status = Topic(RecordMsg, "record_status", qos.realtime, namespace.core)
    timeonly = Topic(TimeOnly, "timeonly", qos.realtime, namespace.core)
    com_delay_get_time = Topic(
        TimeOnly, "com_delay_get_time", qos.realtime, namespace.core
    )
    tp_mode = Topic(TPModeMsg, "tp_mode", qos.realtime, namespace.core)
    spectrometer_status = Topic(
        SpectrometerStatus, "spectrometer_status", qos.realtime, namespace.rx
    )


class service:
    from necst_msgs.srv import (
        ApplySpectralRecordingSetup,
        ClearSpectralRecordingSetup,
        AuthoritySrv,
        CCDCommand,
        ComDelaySrv,
        CoordinateCommand,
        GetAzUnwrapState,
        SetAzUnwrapState,
        DomeSync,
        File,
        ObservationMode,
        ScanBlockCommand,
        SetSpectralRecordingGate,
    )
    from std_srvs.srv import Empty, SetBool, Trigger

    from .utils import Service

    privilege_request = Service(AuthoritySrv, "request", namespace.auth)
    privilege_ping = Service(Empty, "ping", namespace.auth)
    record_file = Service(File, "record_file", namespace.core)
    com_delay = Service(ComDelaySrv, "com_delay", namespace.core)
    raw_coord = Service(CoordinateCommand, "raw_coord", namespace.antenna)
    antenna_remote = Service(SetBool, "set_remote", namespace.antenna)
    az_unwrap_state_get = Service(
        GetAzUnwrapState, "az_unwrap_state/get", namespace.antenna
    )
    az_unwrap_state_set = Service(
        SetAzUnwrapState, "az_unwrap_state/set", namespace.antenna
    )
    scan_block = Service(ScanBlockCommand, "scan_block", namespace.antenna)
    dome_coord = Service(CoordinateCommand, "dome_coord", namespace.dome)
    obsmode = Service(ObservationMode, "obsmode", namespace.ctrl)
    ccd_cmd = Service(CCDCommand, "ccd_cmd", namespace.rx)
    dome_sync = Service(DomeSync, "dome_sync", namespace.dome)
    dome_pid_sync = Service(DomeSync, "dome_pid_sync", namespace.dome)
    chopper_alarm_reset = Service(Trigger, "chopper/alarm_reset", namespace.calib)
    chopper_home = Service(Trigger, "chopper/home", namespace.calib)
    chopper_recover = Service(Trigger, "chopper/recover", namespace.calib)
    apply_spectral_recording_setup = Service(
        ApplySpectralRecordingSetup, "apply_spectral_recording_setup", namespace.rx
    )
    set_spectral_recording_gate = Service(
        SetSpectralRecordingGate, "set_spectral_recording_gate", namespace.rx
    )
    clear_spectral_recording_setup = Service(
        ClearSpectralRecordingSetup, "clear_spectral_recording_setup", namespace.rx
    )
