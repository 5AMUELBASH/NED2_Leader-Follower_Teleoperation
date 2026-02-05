#!/usr/bin/env python3
import sys
import tty
import termios
import select
import asyncio

import rclpy
from rclpy.node import Node

from niryo_ned_ros2_interfaces.srv import ToolCommand, Trigger


GRIPPER_OPEN_POS = 2819
GRIPPER_CLOSE_POS = 1994
GRIPPER_SPEED = 900
GRIPPER_HOLD_TORQUE = 30
GRIPPER_MAX_TORQUE = 150

# If True, call update_tool before every toggle
UPDATE_TOOL_EACH_TOGGLE = False


class GripperToggle(Node):
    def __init__(self):
        super().__init__("ned2_gripper_space_toggle_stdin")

        self.update_tool_client = self.create_client(
            Trigger, "/follower/niryo_robot_tools_commander/update_tool"
        )
        self.open_client = self.create_client(
            ToolCommand, "/follower/niryo_robot/tools/open_gripper"
        )
        self.close_client = self.create_client(
            ToolCommand, "/follower/niryo_robot/tools/close_gripper"
        )

        # tool id we discovered earlier
        self.tool_id = 13

        self.closed = False

        self.get_logger().info("SPACE toggles gripper. q quits.")

    async def wait_for_services(self):
        while rclpy.ok() and not self.update_tool_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for update_tool service...")
        while rclpy.ok() and not self.open_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for open_gripper service...")
        while rclpy.ok() and not self.close_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for close_gripper service...")
        self.get_logger().info("Services available.")

    async def update_tool(self):
        resp = await self.update_tool_client.call_async(Trigger.Request())
        self.get_logger().info(f"update_tool: status={resp.status}, msg='{resp.message}'")
        return resp

    async def _tool_cmd(self, opening: bool):
        req = ToolCommand.Request()
        req.id = int(self.tool_id)
        req.speed = int(GRIPPER_SPEED)
        req.hold_torque = int(GRIPPER_HOLD_TORQUE)
        req.max_torque = int(GRIPPER_MAX_TORQUE)
        req.position = int(GRIPPER_OPEN_POS if opening else GRIPPER_CLOSE_POS)

        client = self.open_client if opening else self.close_client
        label = "OPEN" if opening else "CLOSE"
        self.get_logger().info(f"{label}: id={req.id} pos={req.position}")
        resp = await client.call_async(req)
        self.get_logger().info(f"ToolCommand response state={resp.state}")
        return resp

    async def toggle(self):
        if UPDATE_TOOL_EACH_TOGGLE:
            await self.update_tool()

        self.closed = not self.closed
        await self._tool_cmd(opening=not self.closed)


def get_char_nonblocking():
    """Return a single char if available, otherwise None."""
    dr, _, _ = select.select([sys.stdin], [], [], 0.0)
    if not dr:
        return None
    return sys.stdin.read(1)


async def main_async():
    rclpy.init()
    node = GripperToggle()
    await node.wait_for_services()

    # One-time update_tool
    try:
        await node.update_tool()
    except Exception as e:
        node.get_logger().warn(f"update_tool failed at startup: {e}")

    # Put terminal in raw mode (so we can read single characters)
    fd = sys.stdin.fileno()
    old_settings = termios.tcgetattr(fd)
    tty.setcbreak(fd)

    try:
        while rclpy.ok():
            rclpy.spin_once(node, timeout_sec=0.05)
            ch = get_char_nonblocking()

            if ch is None:
                await asyncio.sleep(0.01)
                continue

            if ch == " ":
                await node.toggle()
            elif ch in ("q", "Q"):
                node.get_logger().info("Quitting.")
                break

            await asyncio.sleep(0.0)

    finally:
        termios.tcsetattr(fd, termios.TCSADRAIN, old_settings)
        node.destroy_node()
        rclpy.shutdown()


if __name__ == "__main__":
    asyncio.run(main_async())
