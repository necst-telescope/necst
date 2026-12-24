import json
import os
import time

from neclib.devices import AntennaMotor as AntennaMotorDevice
from necst_msgs.msg import TimedAzElFloat64, TimedAzElInt64
from std_srvs.srv import SetBool

from ... import config, namespace, service, topic
from ...core import DeviceNode


class AntennaMotor(DeviceNode):
    NodeName = "motor_driver"
    Namespace = namespace.antenna

    def __init__(self) -> None:
        super().__init__(self.NodeName, namespace=self.Namespace)
        self.logger = self.get_logger()

        self.publisher = {
            "speed": topic.antenna_motor_speed.publisher(self),
            "step": topic.antenna_motor_step.publisher(self),
        }
        self.remote_switch_enabled = False
        self.remote_status_publisher = None
        self.antenna_controlled = False
        topic.antenna_speed_cmd.subscription(self, self.speed_command)
        topic.antenna_control_status.subscription(self, self.control_status)
        self.create_timer(1 / 10, self.stream_speed)
        self.create_timer(1 / 10, self.stream_step)
        self.create_timer(5, self.check_command)

        self.last_cmd_time = time.time()

        self.motor = AntennaMotorDevice()
        self.remote_switch_enabled = bool(
            getattr(self.motor, "remote_switch_enabled", False)
            and not getattr(config, "simulator", False)
        )
        if self.remote_switch_enabled:
            self.remote_status_publisher = topic.antenna_remote_status.publisher(self)
            service.antenna_remote.service(self, self.set_remote)
            self._publish_remote_status()
            self.create_timer(1.0, self._publish_remote_status)

    def _publish_remote_status(self) -> None:
        if self.remote_status_publisher is None:
            return
        remote = bool(getattr(self.motor, "remote_enabled", False))
        message = topic.String(
            data=json.dumps(
                {
                    "remote": remote,
                    "state": (
                        "remote_on_requested" if remote else "remote_off_requested"
                    ),
                    "physical_state_confirmed": False,
                    "time_unix": time.time(),
                },
                separators=(",", ":"),
            )
        )
        self.remote_status_publisher.publish(message)

    def control_status(self, msg) -> None:
        self.antenna_controlled = bool(getattr(msg, "controlled", False))

    def set_remote(self, request: SetBool.Request, response: SetBool.Response):
        if not self.remote_switch_enabled:
            response.success = False
            response.message = "Remote switch is disabled by the active site config"
            return response

        requested = bool(request.data)
        mode = "REMOTE" if requested else "LOCAL"
        vector = [1, 1, 0, 0] if requested else [0, 0, 0, 0]
        pid = os.getpid()
        cached_before = bool(getattr(self.motor, "remote_enabled", False))
        self.logger.info(
            f"Remote switch service request received: mode={mode}, "
            f"DO={vector}, cached_before={cached_before}, pid={pid}"
        )
        if self.antenna_controlled:
            response.success = False
            response.message = "Stop antenna control before changing LOCAL/REMOTE mode"
            self.logger.warning(
                f"Remote switch request rejected: mode={mode}, "
                f"reason=antenna_controlled, pid={pid}"
            )
            return response

        try:
            returned_state = bool(self.motor.set_remote(requested))
            cached_after = bool(getattr(self.motor, "remote_enabled", False))
            if returned_state != requested or cached_after != requested:
                raise RuntimeError(
                    "driver DO request state does not match the requested mode "
                    f"(returned={returned_state}, cached={cached_after})"
                )
            self._publish_remote_status()
        except Exception as exc:
            response.success = False
            response.message = f"Remote output request failed: {exc}"
            self.logger.error(f"{response.message}; mode={mode}, pid={pid}")
            return response

        response.success = True
        response.message = (
            f"Remote {'ON' if requested else 'OFF'} DO vector written; "
            "physical switch state is not read back"
        )
        self.logger.info(
            f"Remote switch service request completed: mode={mode}, "
            f"DO={vector}, returned_state={returned_state}, "
            f"cached_after={cached_after}, "
            f"physical_state_confirmed=False, pid={pid}"
        )
        return response

    def check_command(self) -> None:
        if self.remote_switch_enabled and not self.motor.remote_enabled:
            return
        timelimit = config.antenna_command_offset_sec
        if time.time() - self.last_cmd_time > timelimit:
            self.motor.set_speed(0, "az")
            self.motor.set_speed(0, "el")
            self.logger.warning(
                f"No command supplied for {timelimit} s, stopping the antenna",
                throttle_duration_sec=10,
            )

    def speed_command(self, msg: TimedAzElFloat64) -> None:
        if self.remote_switch_enabled and not self.motor.remote_enabled:
            return
        # now = time.time()
        # if msg.time < now - 0.1:
        #     return
        # while msg.time > time.time():
        #     time.sleep(1e-5)
        self.motor.set_speed(msg.az, "az")
        self.motor.set_speed(msg.el, "el")

        self.last_cmd_time = time.time()

    def stream_speed(self) -> None:
        readout_az = self.motor.get_speed("az").to_value("deg/s").item()
        readout_el = self.motor.get_speed("el").to_value("deg/s").item()
        speed_msg = TimedAzElFloat64(
            az=float(readout_az), el=float(readout_el), time=time.time()
        )
        self.publisher["speed"].publish(speed_msg)

    def stream_step(self) -> None:
        readout_az = self.motor.get_step("az")
        readout_el = self.motor.get_step("el")
        step_msg = TimedAzElInt64(az=readout_az, el=readout_el, time=time.time())
        self.publisher["step"].publish(step_msg)


def main(args=None):
    import rclpy

    rclpy.init(args=args)
    node = AntennaMotor()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.motor.set_speed(0.0, "az")
        node.motor.set_speed(0.0, "el")
        node.destroy_node()
        rclpy.try_shutdown()


if __name__ == "__main__":
    main()
