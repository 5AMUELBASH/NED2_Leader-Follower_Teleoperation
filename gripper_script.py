#!/usr/bin/env python3
import asyncio
from pynput import keyboard

import rclpy
from rclpy.node import Node

from niryo_ned_ros2_interfaces.srv import ToolCommand, Trigger

# ---- Your verified working targets ----
GRIPPER_OPEN_POS = 2819
GRIPPER_CLOSE_POS = 19

# Conservative but responsive values
GRIPPER_SPEED = 900
GRIPPER_HOLD_TORQUE = 30
GRIPPER_MAX_TORQUE = 150

# Set True if you want to re-run update_tool before every toggle
UPDATE_TOOL_EACH_TOGGLE = False


class GripperToggle(Node):
    def __init__(self):
        super().__init__("ned2_gripper_space_toggle")

        # Services
        self.update_tool_client = self.create_client(
            Trigger, "/follower/niryo_robot_tools_commander/update_tool"
        )
        self.open_client = self.create_client(
            ToolCommand, "/follower/niryo_robot/tools/open_gripper"
        )
        self.close_client = self.create_client(
            ToolCommand, "/follower/niryo_robot/tools/close_gripper"
        )

        # Topic that revealed the real DXL tool id (e.g. 13)
        self.tool_id = 13  # fallback until we receive /tools/motor
        self.last_tool_position = None

        self.create_subscription(
            # message type is Tool (niryo_ned_ros2_interfaces/msg/Tool)
            # rclpy can import it directly
            __import__("niryo_ned_ros2_interfaces.msg").msg.Tool,
            "/follower/niryo_robot_hardware/tools/motor",
            self._on_tool_motor,
            10,
        )

        self._closed = False
        self._event = asyncio.Event()
        self._quit = False

        self.get_logger().info("Gripper toggle node started.")
        self.get_logger().info("SPACE toggles open/close, ESC quits.")

    def _on_tool_motor(self, msg):
        # Track discovered tool id + last position
        try:
            self.tool_id = int(msg.id)
            self.last_tool_position = int(msg.position)
        except Exception:
            pass

    async def wait_for_services(self):
        while rclpy.ok() and not self.update_tool_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for update_tool service...")
        while rclpy.ok() and not self.open_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for open_gripper service...")
        while rclpy.ok() and not self.close_client.wait_for_service(timeout_sec=1.0):
            self.get_logger().info("Waiting for close_gripper service...")
        self.get_logger().info("Services available.")

    async def update_tool(self):
        req = Trigger.Request()
        fut = self.update_tool_client.call_async(req)
        resp = await fut
        self.get_logger().info(f"update_tool: status={resp.status}, msg='{resp.message}'")
        return resp

    async def command_gripper(self, target_pos: int, opening: bool):
        req = ToolCommand.Request()
        req.id = int(self.tool_id)
        req.position = int(target_pos)
        req.speed = int(GRIPPER_SPEED)
        req.hold_torque = int(GRIPPER_HOLD_TORQUE)
        req.max_torque = int(GRIPPER_MAX_TORQUE)

        label = "OPEN" if opening else "CLOSE"
        self.get_logger().info(
            f"{label} -> tool_id={req.id}, target={req.position}, "
            f"speed={req.speed}, hold={req.hold_torque}, max={req.max_torque}"
        )

        client = self.open_client if opening else self.close_client
        fut = client.call_async(req)
        resp = await fut
        self.get_logger().info(f"ToolCommand response state={resp.state}")
        return resp

    def toggle(self):
        self._closed = not self._closed
        self._event.set()

    def request_quit(self):
        self._quit = True
        self._event.set()

    async def loop(self):
        await self.wait_for_services()

        # One-time tool update is usually enough
        try:
            await self.update_tool()
        except Exception as e:
            self.get_logger().warn(f"update_tool failed at startup: {e}")

        while rclpy.ok() and not self._quit:
            await self._event.wait()
            self._event.clear()
            if self._quit:
                break

            try:
                if UPDATE_TOOL_EACH_TOGGLE:
                    await self.update_tool()

                if self._closed:
                    await self.command_gripper(GRIPPER_CLOSE_POS, opening=False)
                else:
                    await self.command_gripper(GRIPPER_OPEN_POS, opening=True)

            except Exception as e:
                self.get_logger().error(f"Gripper command failed: {e}")

        self.get_logger().info("Exiting gripper toggle loop.")


def start_keyboard_listener(node: GripperToggle):
    def on_press(key):
        if key == keyboard.Key.space:
            node.toggle()
        elif key == keyboard.Key.esc:
            node.request_quit()
            return False  # stop listener

    listener = keyboard.Listener(on_press=on_press)
    listener.daemon = True
    listener.start()
    return listener


async def async_spin(node: GripperToggle):
    asyncio.create_task(node.loop())
    try:
        while rclpy.ok() and not node._quit:
            rclpy.spin_once(node, timeout_sec=0.1)
            await asyncio.sleep(0.0)
    finally:
        node.destroy_node()
        rclpy.shutdown()


def main():
    rclpy.init()
    node = GripperToggle()
    start_keyboard_listener(node)
    asyncio.run(async_spin(node))


if __name__ == "__main__":
    main()
