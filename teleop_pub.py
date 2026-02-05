#!/usr/bin/env python3
import asyncio
import math

import rclpy
from rclpy.node import Node
from rclpy.action import ActionClient

from sensor_msgs.msg import JointState
from trajectory_msgs.msg import JointTrajectory, JointTrajectoryPoint
from builtin_interfaces.msg import Duration
from control_msgs.action import FollowJointTrajectory


class LeaderFollowerTeleopActionOptimized(Node):
    def __init__(self):
        super().__init__("ned2_leader_follower_teleop_action_optimized")

        self.leader_js_topic = "/leader/joint_states"
        self.action_name = (
            "/follower/niryo_robot_follow_joint_trajectory_controller/"
            "follow_joint_trajectory"
        )

        self.leader_joint_state: JointState | None = None
        self.create_subscription(JointState, self.leader_js_topic, self._on_leader_js, 10)

        self.client = ActionClient(self, FollowJointTrajectory, self.action_name)

        # ---- Tuning knobs ----
        self.rate_hz = 15.0          # try 15; if stable you can try 20
        self.point_time = 0.15       # seconds, should be close to 1/rate_hz
        self.deadband_rad = 0.01     # ~0.57 degrees, reduce if you want more sensitivity
        # ----------------------

        self._sending = False
        self._last_sent_pos: list[float] | None = None
        self._last_sent_names: list[str] | None = None

        self.timer = self.create_timer(1.0 / self.rate_hz, self._tick)
        self.get_logger().info("Optimized teleop node created. Waiting for action server...")

    def _on_leader_js(self, msg: JointState):
        # Must have matching name/position
        if not msg.name or not msg.position or len(msg.name) != len(msg.position):
            return
        self.leader_joint_state = msg

    def _moved_enough(self, names: list[str], pos: list[float]) -> bool:
        # First send always
        if self._last_sent_pos is None or self._last_sent_names is None:
            return True

        # If joint order changed, send immediately and reset reference
        if names != self._last_sent_names or len(pos) != len(self._last_sent_pos):
            return True

        # Max absolute joint delta
        max_delta = 0.0
        for a, b in zip(pos, self._last_sent_pos):
            d = abs(a - b)
            if d > max_delta:
                max_delta = d
        return max_delta >= self.deadband_rad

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

            goal_handle = await self.client.send_goal_async(goal)

            if not goal_handle.accepted:
                self.get_logger().warn("Goal rejected by action server.")
                return

            # Update "last sent" only if accepted
            self._last_sent_names = list(joint_names)
            self._last_sent_pos = list(positions)

            # We intentionally do NOT wait for result and we do NOT cancel.
            # This keeps traffic low and avoids jerk from cancel spam.

        finally:
            self._sending = False

    def _tick(self):
        if self.leader_joint_state is None:
            return

        if self._sending:
            return

        js = self.leader_joint_state
        names = list(js.name)
        pos = list(js.position)

        if not self._moved_enough(names, pos):
            return

        self._sending = True
        asyncio.create_task(self._send_goal(names, pos))


async def async_spin(node: Node):
    try:
        while rclpy.ok():
            rclpy.spin_once(node, timeout_sec=0.1)
            await asyncio.sleep(0.0)
    finally:
        node.destroy_node()
        rclpy.shutdown()


def main():
    rclpy.init()
    node = LeaderFollowerTeleopActionOptimized()

    while rclpy.ok() and not node.client.wait_for_server(timeout_sec=1.0):
        node.get_logger().info("Still waiting for FollowJointTrajectory action server...")

    node.get_logger().info("Action server ready. Optimized teleop running.")
    asyncio.run(async_spin(node))


if __name__ == "__main__":
    main()
