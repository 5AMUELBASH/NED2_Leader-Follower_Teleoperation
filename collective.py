#!/usr/bin/env python3
import sys
import time
import threading
import queue

import rclpy
from rclpy.node import Node
from rclpy.action import ActionClient
from rclpy.executors import MultiThreadedExecutor
from rclpy.qos import qos_profile_sensor_data

from sensor_msgs.msg import JointState
from trajectory_msgs.msg import JointTrajectory, JointTrajectoryPoint
from builtin_interfaces.msg import Duration
from control_msgs.action import FollowJointTrajectory

from niryo_ned_ros2_interfaces.srv import ToolCommand, Trigger
from niryo_ned_ros2_interfaces.msg import Tool


# ---- Verified working targets ----
GRIPPER_OPEN_POS = 2900
GRIPPER_CLOSE_POS = 1900

GRIPPER_SPEED = 900
GRIPPER_HOLD_TORQUE = 150
GRIPPER_MAX_TORQUE = 150

UPDATE_TOOL_EACH_TOGGLE = False


def keyboard_thread(key_events: "queue.Queue[str]", stop_flag: threading.Event):
    """
    Very simple keyboard reader:
      - SPACE toggles
      - q quits
    Requires running in a real terminal (stdin is a TTY).
    """
    if not sys.stdin.isatty():
        # If this prints, run from a real terminal (not an IDE run pane)
        print("[WARN] stdin is not a TTY; keyboard control may not work. Run from a terminal.")
    print("[KEYS] SPACE toggles gripper, q quits.")

    # Line-buffered terminals won’t deliver single chars without Enter,
    # so we just read full lines and interpret them.
    # To toggle quickly: press SPACE then ENTER (or just type 't' then ENTER).
    # If you want true single-key capture everywhere, we can switch to curses later.
    while not stop_flag.is_set():
        try:
            line = sys.stdin.readline()
            if line == "":
                # EOF
                stop_flag.set()
                break
            line = line.strip("\n")
            if line == " " or line.lower() == "t" or line == "":
                # empty line = Enter (useful), 't' = toggle, ' ' = space
                key_events.put("TOGGLE")
            elif line.lower() == "q":
                key_events.put("QUIT")
                stop_flag.set()
                break
        except Exception:
            stop_flag.set()
            break


class LeaderFollowerTeleopWithGripper(Node):
    def __init__(self):
        super().__init__("ned2_leader_follower_teleop_with_gripper")

        # ---- Teleop (your previous behavior) ----
        self.leader_js_topic = "/leader/joint_states"
        self.action_name = (
            "/follower/niryo_robot_follow_joint_trajectory_controller/"
            "follow_joint_trajectory"
        )

        self.leader_joint_state: JointState | None = None

        # IMPORTANT: sensor-data QoS to match typical joint_states publisher
        self.create_subscription(
            JointState, self.leader_js_topic, self._on_leader_js, qos_profile_sensor_data
        )

        self.client = ActionClient(self, FollowJointTrajectory, self.action_name)

        self.rate_hz = 5.0
        self.point_time = 0.3

        self._goal_handle = None
        self._sending = False

        self.teleop_timer = self.create_timer(1.0 / self.rate_hz, self._tick)

        # ---- Gripper ----
        self.update_tool_client = self.create_client(
            Trigger, "/follower/niryo_robot_tools_commander/update_tool"
        )
        self.open_client = self.create_client(
            ToolCommand, "/follower/niryo_robot/tools/open_gripper"
        )
        self.close_client = self.create_client(
            ToolCommand, "/follower/niryo_robot/tools/close_gripper"
        )

        self.tool_id = 13
        self.last_tool_position = None
        self.create_subscription(
            Tool,
            "/follower/niryo_robot_hardware/tools/motor",
            self._on_tool_motor,
            qos_profile_sensor_data,
        )

        self._gripper_closed = False
        self._gripper_busy = False

        # Keyboard events
        self.key_events: queue.Queue[str] = queue.Queue()
        self.stop_flag = threading.Event()
        self.key_timer = self.create_timer(0.05, self._poll_keys)  # 20 Hz

        # Startup init
        self.startup_timer = self.create_timer(0.5, self._startup_step)
        self._startup_done = False

        self.get_logger().info("Node created. Waiting for action server + gripper services...")

        # Helpful: prove we’re receiving joint states
        self._last_js_time = None
        self._js_watchdog = self.create_timer(2.0, self._watchdog)

    # ---------- Watchdog ----------
    def _watchdog(self):
        if self._last_js_time is None:
            self.get_logger().warn(
                "No /leader/joint_states received yet. If leader is moving, this is likely QoS or DDS mismatch."
            )

    # ---------- Subscriptions ----------
    def _on_leader_js(self, msg: JointState):
        self.leader_joint_state = msg
        self._last_js_time = self.get_clock().now()

    def _on_tool_motor(self, msg: Tool):
        try:
            self.tool_id = int(msg.id)
            self.last_tool_position = int(msg.position)
        except Exception:
            pass

    # ---------- Startup ----------
    def _startup_step(self):
        if self._startup_done:
            return

        # Wait for action server
        if not self.client.wait_for_server(timeout_sec=0.0):
            self.get_logger().info("Waiting for FollowJointTrajectory action server...")
            return

        # Wait for gripper services
        if not self.update_tool_client.wait_for_service(timeout_sec=0.0):
            self.get_logger().info("Waiting for update_tool service...")
            return
        if not self.open_client.wait_for_service(timeout_sec=0.0):
            self.get_logger().info("Waiting for open_gripper service...")
            return
        if not self.close_client.wait_for_service(timeout_sec=0.0):
            self.get_logger().info("Waiting for close_gripper service...")
            return

        self.get_logger().info("Action server ready, gripper services available. Teleop running.")

        # One-time update_tool
        try:
            fut = self.update_tool_client.call_async(Trigger.Request())
            fut.add_done_callback(self._on_update_tool_done)
        except Exception as e:
            self.get_logger().warn(f"update_tool failed at startup: {e}")

        self._startup_done = True
        self.startup_timer.cancel()

    def _on_update_tool_done(self, fut):
        try:
            resp = fut.result()
            self.get_logger().info(f"update_tool: status={resp.status}, msg='{resp.message}'")
        except Exception as e:
            self.get_logger().warn(f"update_tool response error: {e}")

    # ---------- Teleop (same behavior as your previous script) ----------
    def _tick(self):
        if self.leader_joint_state is None:
            return
        if self._sending:
            return

        self._sending = True
        js = self.leader_joint_state
        self._send_goal(js.name, js.position)

    def _send_goal(self, joint_names, positions):
        goal = FollowJointTrajectory.Goal()

        traj = JointTrajectory()
        traj.joint_names = list(joint_names)

        pt = JointTrajectoryPoint()
        pt.positions = list(positions)

        dur = Duration()
        dur.sec = int(self.point_time)
        dur.nanosec = int((self.point_time - int(self.point_time)) * 1e9)
        pt.time_from_start = dur

        traj.points = [pt]
        goal.trajectory = traj

        # Best-effort cancel previous goal (UNCHANGED)
        if self._goal_handle is not None:
            try:
                self._goal_handle.cancel_goal_async()
            except Exception:
                pass

        send_future = self.client.send_goal_async(goal)
        send_future.add_done_callback(self._on_goal_response)

    def _on_goal_response(self, fut):
        try:
            goal_handle = fut.result()
            if not goal_handle.accepted:
                self.get_logger().warn("Goal rejected by action server.")
            self._goal_handle = goal_handle
        except Exception as e:
            self.get_logger().error(f"send_goal_async failed: {e}")
        finally:
            self._sending = False

    # ---------- Keyboard + gripper ----------
    def _poll_keys(self):
        # Drain key events quickly
        while not self.key_events.empty():
            evt = self.key_events.get_nowait()
            if evt == "TOGGLE":
                self._toggle_gripper()
            elif evt == "QUIT":
                self.get_logger().info("Quit requested.")
                self.stop_flag.set()
                rclpy.shutdown()
                return

    def _toggle_gripper(self):
        if not self._startup_done:
            self.get_logger().warn("Not ready yet (waiting for services/action server).")
            return
        if self._gripper_busy:
            return

        self._gripper_busy = True
        self._gripper_closed = not self._gripper_closed

        if UPDATE_TOOL_EACH_TOGGLE:
            fut = self.update_tool_client.call_async(Trigger.Request())
            fut.add_done_callback(lambda _: self._do_gripper_command())
        else:
            self._do_gripper_command()

    def _do_gripper_command(self):
        req = ToolCommand.Request()
        req.id = int(self.tool_id)
        req.speed = int(GRIPPER_SPEED)
        req.hold_torque = int(GRIPPER_HOLD_TORQUE)
        req.max_torque = int(GRIPPER_MAX_TORQUE)

        opening = not self._gripper_closed
        req.position = int(GRIPPER_OPEN_POS if opening else GRIPPER_CLOSE_POS)

        client = self.open_client if opening else self.close_client
        label = "OPEN" if opening else "CLOSE"
        self.get_logger().info(f"{label} -> tool_id={req.id}, target={req.position}")

        fut = client.call_async(req)
        fut.add_done_callback(self._on_gripper_done)

    def _on_gripper_done(self, fut):
        try:
            resp = fut.result()
            self.get_logger().info(f"ToolCommand response state={resp.state}")
        except Exception as e:
            self.get_logger().error(f"Gripper service call failed: {e}")
        finally:
            self._gripper_busy = False


def main():
    rclpy.init()
    node = LeaderFollowerTeleopWithGripper()

    # Start keyboard reader thread
    t = threading.Thread(target=keyboard_thread, args=(node.key_events, node.stop_flag), daemon=True)
    t.start()

    executor = MultiThreadedExecutor(num_threads=4)
    executor.add_node(node)

    try:
        executor.spin()
    finally:
        node.destroy_node()
        if rclpy.ok():
            rclpy.shutdown()


if __name__ == "__main__":
    main()
