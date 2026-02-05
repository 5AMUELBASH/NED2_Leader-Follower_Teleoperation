#!/usr/bin/env python3
import asyncio
import sys
import tty
import termios
import select

import rclpy
from rclpy.node import Node
from rclpy.action import ActionClient

from sensor_msgs.msg import JointState
from trajectory_msgs.msg import JointTrajectory, JointTrajectoryPoint
from builtin_interfaces.msg import Duration
from control_msgs.action import FollowJointTrajectory

from niryo_ned_ros2_interfaces.srv import ToolCommand, Trigger
from niryo_ned_ros2_interfaces.msg import Tool


# -------------------------
# Gripper parameters (your verified targets)
# -------------------------
GRIPPER_OPEN_POS = 2819
GRIPPER_CLOSE_POS = 1994
GRIPPER_SPEED = 900
GRIPPER_HOLD_TORQUE = 30
GRIPPER_MAX_TORQUE = 150

# If True, call update_tool before every toggle (more robust, slightly slower)
UPDATE_TOOL_EACH_TOGGLE = False


def get_char_nonblocking():
    """Return a single char if available on stdin, else None."""
    dr, _, _ = select.select([sys.stdin], [], [], 0.0)
    if not dr:
        return None
    return sys.stdin.read(1)


class LeaderFollowerTeleopWithGripper(Node):
    def __init__(self):
        super().__init__("ned2_leader_follower_teleop_with_gripper")

        # -------------------------
        # Joint teleop (your original)
        # -------------------------
        self.leader_js_topic = "/leader/joint_states"
        self.action_name = (
            "/follower/niryo_robot_follow_joint_trajectory_controller/"
            "follow_joint_trajectory"
        )

        self.leader_joint_state: JointState | None = None
        self.create_subscription(JointState, self.leader_js_topic, self._on_leader_js, 10)

        self.client = ActionClient(self, FollowJointTrajectory, self.action_name)

        self.rate_hz = 5.0
        self.point_time = 0.3

        self._goal_handle = None
        self._sending = False
        self.timer = self.create_timer(1.0 / self.rate_hz, self._tick)

        # -------------------------
        # Gripper control (ROS services)
        # -------------------------
        self.update_tool_client = self.create_client(
            Trigger, "/follower/niryo_robot_tools_commander/update_tool"
        )
        self.open_client = self.create_client(
            ToolCommand, "/follower/niryo_robot/tools/open_gripper"
        )
        self.close_client = self.create_client(
            ToolCommand, "/follower/niryo_robot/tools/close_gripper"
        )

        # Track tool id from /tools/motor (fallback to known 13)
        self.tool_id = 13
        self.last_tool_position = None
        self.create_subscription(
            Tool,
            "/follower/niryo_robot_hardware/tools/motor",
            self._on_tool_motor,
            10,
        )

        self._gripper_closed = False

        self.get_logger().info("Node created.")
        self.get_logger().info("Waiting for action server + gripper services...")
        self.get_logger().info("Controls: SPACE toggles gripper, q quits.")

    # -------------------------
    # Callbacks
    # -------------------------
    def _on_leader_js(self, msg: JointState):
        self.leader_joint_state = msg

    def _on_tool_motor(self, msg: Tool):
        try:
            self.tool_id = int(msg.id)
            self.last_tool_position = int(msg.position)
        except Exception:
            pass

    # -------------------------
    # Joint goal sending
    # -------------------------
    async def _send_goal(self, joint_names, positions):
        try:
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

            # Best-effort cancel previous goal
            if self._goal_handle is not None:
                try:
                    await self._goal_handle.cancel_goal_async()
                except Exception:
                    pass

            send_future = self.client.send_goal_async(goal)
            goal_handle = await send_future

            if not goal_handle.accepted:
                self.get_logger().warn("Goal rejected by action server.")
            self._goal_handle = goal_handle
        finally:
            self._sending = False

    def _tick(self):
        if self.leader_joint_state is None:
            return
        if self._sending:
            return
        self._sending = True
        js = self.leader_joint_state
        asyncio.create_task(self._send_goal(js.name, js.position))

    # -------------------------
    # Gripper service calls
    # -------------------------
    async def wait_for_gripper_services(self):
        while rclpy.ok() and not self.update_tool_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for update_tool service...")
        while rclpy.ok() and not self.open_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for open_gripper service...")
        while rclpy.ok() and not self.close_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for close_gripper service...")
        self.get_logger().info("Gripper services available.")

    async def update_tool(self):
        resp = await self.update_tool_client.call_async(Trigger.Request())
        self.get_logger().info(f"update_tool: status={resp.status}, msg='{resp.message}'")
        return resp

    async def command_gripper(self, opening: bool):
        req = ToolCommand.Request()
        req.id = int(self.tool_id)
        req.position = int(GRIPPER_OPEN_POS if opening else GRIPPER_CLOSE_POS)
        req.speed = int(GRIPPER_SPEED)
        req.hold_torque = int(GRIPPER_HOLD_TORQUE)
        req.max_torque = int(GRIPPER_MAX_TORQUE)

        client = self.open_client if opening else self.close_client
        label = "OPEN" if opening else "CLOSE"
        self.get_logger().info(f"{label} -> tool_id={req.id}, target={req.position}")

        resp = await client.call_async(req)
        self.get_logger().info(f"ToolCommand response state={resp.state}")
        return resp

    async def toggle_gripper(self):
        if UPDATE_TOOL_EACH_TOGGLE:
            await self.update_tool()

        self._gripper_closed = not self._gripper_closed
        opening = not self._gripper_closed
        await self.command_gripper(opening=opening)

    # -------------------------
    # Main loop: spins ROS + reads keyboard from terminal
    # -------------------------
    async def run(self):
        # Wait for servers/services once at startup
        while rclpy.ok() and not self.client.wait_for_server(timeout_sec=1.0):
            self.get_logger().info("Still waiting for FollowJointTrajectory action server...")
        self.get_logger().info("Action server ready.")

        await self.wait_for_gripper_services()

        # One-time tool update at startup
        try:
            await self.update_tool()
        except Exception as e:
            self.get_logger().warn(f"update_tool failed at startup: {e}")

        # Raw terminal mode for single-key reads
        fd = sys.stdin.fileno()
        old_settings = termios.tcgetattr(fd)
        tty.setcbreak(fd)

        try:
            while rclpy.ok():
                # Spin ROS in small steps
                rclpy.spin_once(self, timeout_sec=0.05)

                ch = get_char_nonblocking()
                if ch is None:
                    await asyncio.sleep(0.01)
                    continue

                if ch == " ":
                    # Space toggles gripper (async)
                    asyncio.create_task(self.toggle_gripper())
                elif ch in ("q", "Q"):
                    self.get_logger().info("Quit requested (q).")
                    break

                await asyncio.sleep(0.0)

        finally:
            termios.tcsetattr(fd, termios.TCSADRAIN, old_settings)


def main():
    rclpy.init()
    node = LeaderFollowerTeleopWithGripper()
    try:
        asyncio.run(node.run())
    finally:
        node.destroy_node()
        rclpy.shutdown()


if __name__ == "__main__":
    main()
