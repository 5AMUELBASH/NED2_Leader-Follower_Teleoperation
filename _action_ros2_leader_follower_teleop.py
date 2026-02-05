#!/usr/bin/env python3
import asyncio
import time

import rclpy
from rclpy.node import Node
from rclpy.action import ActionClient

from sensor_msgs.msg import JointState
from trajectory_msgs.msg import JointTrajectory, JointTrajectoryPoint
from builtin_interfaces.msg import Duration
from control_msgs.action import FollowJointTrajectory


class LeaderFollowerTeleopAction(Node):
    def __init__(self):
        super().__init__("ned2_leader_follower_teleop_action")

        self.leader_js_topic = "/leader/joint_states"
        self.action_name = (
            "/follower/niryo_robot_follow_joint_trajectory_controller/"
            "follow_joint_trajectory"
        )

        self.leader_joint_state: JointState | None = None
        self.create_subscription(JointState, self.leader_js_topic, self._on_leader_js, 10)

        self.client = ActionClient(self, FollowJointTrajectory, self.action_name)

        # Action-based teleop tuning
        self.rate_hz = 5.0
        self.point_time = 0.3  # seconds; should be >= 1/rate_hz

        self._goal_handle = None
        self._sending = False  # prevent piling up tasks

        self.timer = self.create_timer(1.0 / self.rate_hz, self._tick)
        self.get_logger().info("Node created. Waiting for action server...")

    def _on_leader_js(self, msg: JointState):
        self.leader_joint_state = msg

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

            # Send goal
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

        # Avoid stacking async tasks if network/controller lags
        if self._sending:
            return

        self._sending = True
        js = self.leader_joint_state
        asyncio.create_task(self._send_goal(js.name, js.position))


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
    node = LeaderFollowerTeleopAction()

    # Jazzy: wait_for_server() is synchronous and returns bool
    while rclpy.ok() and not node.client.wait_for_server(timeout_sec=1.0):
        node.get_logger().info("Still waiting for FollowJointTrajectory action server...")

    node.get_logger().info("Action server ready. Teleop running.")
    asyncio.run(async_spin(node))


if __name__ == "__main__":
    main()
