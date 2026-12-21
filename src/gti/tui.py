"""Interactive single-peer application. Radio work belongs to ConnectionManager."""
from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Optional

from aiohttp import web
from rich.text import Text
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.widgets import Footer, Header, Input, OptionList, ProgressBar, RichLog, Static, Switch
from textual.widgets.option_list import Option

from .config import Config, load_config, save_inference_settings
from .connection import ConnectionManager, PeerInfo
from .llm_proxy import create_app


_RECONNECT = "/reconnect"
_SEND = "/send"
_COMMANDS = (_RECONNECT, _SEND)


def _matching_command(value: str) -> Optional[str]:
    lowered = value.lower()
    if not lowered.startswith("/"):
        return None
    for command in _COMMANDS:
        if command.startswith(lowered):
            return command
    return None


def _is_command_prefix(value: str) -> bool:
    return _matching_command(value) is not None


def _format_size(size: int) -> str:
    value = float(size)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if value < 1024 or unit == "GiB":
            if unit == "B":
                return f"{int(value)} B"
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{size} B"


class TransferRow(Horizontal):
    """One active upload/download with a live Textual progress bar."""

    def __init__(self, key: tuple[str, str], label: str, total: int) -> None:
        super().__init__(classes="transfer")
        self.transfer_key = key
        self._label = Static(Text(label), classes="transfer-label")
        self._bar = ProgressBar(
            total=max(total, 1),
            show_percentage=True,
            show_eta=False,
        )
        if total <= 0:
            self._bar.update(total=1, progress=1)

    def compose(self) -> ComposeResult:
        yield self._label
        yield self._bar

    def set_progress(self, done: int, total: int) -> None:
        if total > 0:
            self._bar.update(total=total, progress=min(max(done, 0), total))
        else:
            self._bar.update(total=1, progress=1)


class ChatInput(Input):
    """Complete a visible slash command without stealing normal Tab navigation."""

    BINDINGS = [Binding("tab", "complete_command", show=False, priority=True)]

    def check_action(self, action: str, parameters: tuple) -> Optional[bool]:
        if action == "complete_command":
            return _is_command_prefix(self.value)
        return super().check_action(action, parameters)

    def action_complete_command(self) -> None:
        command = _matching_command(self.value)
        if command is None:
            return
        self.value = command + (" " if command == _SEND else "")
        self.cursor_position = len(self.value)


class GTIApp(App[None]):
    TITLE = "GTI"
    CSS = """
    Screen { layout: vertical; }
    #status { height: 2; padding: 0 1; }
    #peer { height: 2; padding: 0 1; }
    #warning { height: 2; padding: 0 1; color: $warning; }
    #services { height: 3; padding: 0 1; }
    #services Static { width: auto; padding: 1 1 0 0; }
    #services Switch { margin-right: 2; }
    #endpoint { height: 2; padding: 0 1; }
    #transfers { height: auto; max-height: 6; padding: 0 1; }
    .transfer { height: 1; }
    .transfer-label { width: 34; height: 1; }
    .transfer ProgressBar { width: 1fr; height: 1; }
    #messages { height: 1fr; border: round $primary; }
    #commands { display: none; height: 4; border: round $primary; }
    #chat { height: 3; }
    """
    BINDINGS = [("ctrl+q", "quit", "Quit")]

    def __init__(self, config: Config, *, manager: Optional[ConnectionManager] = None) -> None:
        super().__init__()
        self.config = config
        self.manager = manager or ConnectionManager(config)
        self.manager.add_callbacks(
            on_status=self._status_changed,
            on_message=self._message_received,
            on_peer=self._peer_changed,
            on_file=self._file_received,
            on_transfer_progress=self._transfer_progress,
            on_transfer_error=self._transfer_error,
        )
        self._proxy_runner: Optional[web.AppRunner] = None
        self._proxy_lock = asyncio.Lock()
        self._use_inference = False
        self._ui_ready = False
        self._transfers: dict[tuple[str, str], TransferRow] = {}
        self._send_tasks: set["asyncio.Task[None]"] = set()

    def compose(self) -> ComposeResult:
        yield Header()
        yield Static("Starting…", id="status")
        yield Static("Peer: not connected", id="peer")
        yield Static("Private networks only: GTI peers are not authenticated or encrypted.", id="warning")
        with Horizontal(id="services"):
            yield Static("Host inference")
            yield Switch(value=self.config.host_inference, id="host")
            yield Static("Use peer inference")
            yield Switch(value=self.config.use_inference, id="use")
        yield Static("Inference proxy: off", id="endpoint")
        yield Vertical(id="transfers")
        yield RichLog(id="messages", wrap=True, markup=False, highlight=False)
        yield OptionList(
            Option("/reconnect    Restart BLE connection  [Tab to complete]", id="reconnect"),
            Option("/send <path>  Send a file to the peer  [Tab to complete]", id="send"),
            id="commands",
        )
        yield ChatInput(placeholder="Message peer or type / for commands", id="chat")
        yield Footer()

    async def on_mount(self) -> None:
        self._ui_ready = True
        self.query_one("#chat", Input).focus()
        if self.config.host_inference and not self._set_host(True):
            self._reset_switch("host")
        if self.config.use_inference and not await self._set_proxy(True):
            self._reset_switch("use")
        self.manager.start()

    async def on_unmount(self) -> None:
        self._ui_ready = False
        self._use_inference = False
        for task in list(self._send_tasks):
            task.cancel()
        if self._send_tasks:
            await asyncio.gather(*self._send_tasks, return_exceptions=True)
        await self.manager.stop()
        async with self._proxy_lock:
            if self._proxy_runner is not None:
                await self._proxy_runner.cleanup()
                self._proxy_runner = None

    def _status_changed(self, status: str) -> None:
        if self._ui_ready:
            self.query_one("#status", Static).update(Text(f"{self.config.name}: {status}"))

    def _peer_changed(self, info: Optional[PeerInfo]) -> None:
        if not self._ui_ready:
            return
        label = "Peer: not connected" if info is None else (
            f"Peer: {info.name}  |  inference: {'available' if info.host_inference else 'off'}"
        )
        self.query_one("#peer", Static).update(Text(label))

    def _message_received(self, name: str, message: str) -> None:
        if self._ui_ready:
            self.query_one("#messages", RichLog).write(Text(f"{name}: {message}"))

    def _log_message(self, message: str) -> None:
        self.query_one("#messages", RichLog).write(Text(message))

    def _transfer_progress(
        self, direction: str, name: str, done: int, total: int
    ) -> None:
        if not self._ui_ready:
            return
        key = (direction, name)
        row = self._transfers.get(key)
        if row is None:
            action = "Sending" if direction == "send" else "Receiving"
            label = f"{action} {name} ({_format_size(total)})"
            row = TransferRow(key, label, total)
            self._transfers[key] = row
            self.query_one("#transfers", Vertical).mount(row)
        row.set_progress(done, total)

    def _finish_transfer(self, direction: str, name: str) -> None:
        row = self._transfers.pop((direction, name), None)
        if row is not None:
            row.remove()

    def _file_received(self, name: str, path: Path) -> None:
        if not self._ui_ready:
            return
        self._finish_transfer("receive", name)
        self._log_message(f"Received file {name!r} saved to {path}")

    def _transfer_error(self, direction: str, name: str, message: str) -> None:
        if not self._ui_ready:
            return
        self._finish_transfer(direction, name)
        action = "Sending" if direction == "send" else "Receiving"
        self._log_message(f"{action} {name!r} failed: {message}")

    def _start_send(self, path: Path) -> None:
        task = asyncio.create_task(self._send_file(path))
        self._send_tasks.add(task)
        task.add_done_callback(self._send_tasks.discard)

    async def _send_file(self, path: Path) -> None:
        try:
            await self.manager.send_file(path)
        except asyncio.CancelledError:
            raise
        except Exception:
            return
        if self._ui_ready:
            self._finish_transfer("send", path.name)
            self._log_message(f"Sent file {path}")

    def on_input_changed(self, event: Input.Changed) -> None:
        if event.input.id == "chat":
            self.query_one("#commands", OptionList).display = _is_command_prefix(event.value)

    def on_option_list_option_selected(self, event: OptionList.OptionSelected) -> None:
        if event.option_list.id == "commands":
            chat = self.query_one("#chat", ChatInput)
            chat.value = _RECONNECT if event.option.id == "reconnect" else _SEND + " "
            chat.cursor_position = len(chat.value)
            chat.focus()

    async def on_input_submitted(self, event: Input.Submitted) -> None:
        message = event.value.strip()
        if not message:
            return
        if message.startswith("/"):
            lowered = message.lower()
            if len(message) > 1 and _RECONNECT.startswith(lowered):
                event.input.value = ""
                self._log_message("Reconnecting…")
                await self.manager.reconnect()
            elif lowered == _SEND or lowered.startswith(_SEND + " "):
                event.input.value = ""
                parts = message.split(None, 1)
                if len(parts) < 2 or not parts[1].strip():
                    self._log_message("Usage: /send <filepath>")
                    return
                raw_path = parts[1].strip()
                if (len(raw_path) >= 2 and raw_path[0] == raw_path[-1]
                        and raw_path[0] in ("'", '"')):
                    raw_path = raw_path[1:-1]
                path = Path(raw_path).expanduser()
                if not path.is_file():
                    self._log_message(f"No such file: {path}")
                    return
                self._start_send(path)
            else:
                self._log_message(f"Unknown command: {message}")
            return
        try:
            await self.manager.send_chat(message)
        except Exception as exc:
            self.query_one("#messages", RichLog).write(Text(f"Message not sent: {exc}"))
            return
        event.input.value = ""
        self.query_one("#messages", RichLog).write(Text(f"{self.config.name}: {message}"))

    def _reset_switch(self, name: str) -> None:
        switch = self.query_one(f"#{name}", Switch)
        with switch.prevent(Switch.Changed):
            switch.value = False

    def _set_host(self, enabled: bool) -> bool:
        try:
            self.manager.set_host_inference(enabled)
            return True
        except (ValueError, ImportError) as exc:
            self.query_one("#messages", RichLog).write(Text(f"Cannot host inference: {exc}"))
            return False

    async def _set_proxy(self, enabled: bool) -> bool:
        self._use_inference = enabled
        async with self._proxy_lock:
            if enabled and self._proxy_runner is None:
                runner = web.AppRunner(
                    create_app(lambda: self.manager.peer if self._use_inference else None),
                    handler_cancellation=True,
                )
                try:
                    await runner.setup()
                    await web.TCPSite(runner, "127.0.0.1", self.config.inference_port).start()
                except (OSError, ValueError) as exc:
                    await runner.cleanup()
                    self._use_inference = False
                    self.query_one("#messages", RichLog).write(Text(f"Cannot start proxy: {exc}"))
                    return False
                self._proxy_runner = runner
            elif not enabled and self._proxy_runner is not None:
                await self._proxy_runner.cleanup()
                self._proxy_runner = None
            endpoint = (f"Inference proxy: http://127.0.0.1:{self.config.inference_port}/v1"
                        if self._proxy_runner is not None else "Inference proxy: off")
            self.query_one("#endpoint", Static).update(Text(endpoint))
        return True

    async def on_switch_changed(self, event: Switch.Changed) -> None:
        if event.switch.id == "host":
            if not self._set_host(event.value):
                self._reset_switch("host")
                return
            settings = {"host_inference": event.value}
        elif event.switch.id == "use":
            if not await self._set_proxy(event.value):
                self._reset_switch("use")
                return
            settings = {"use_inference": event.value}
        else:
            return
        try:
            save_inference_settings(self.config, **settings)
        except (OSError, ValueError) as exc:
            self.query_one("#messages", RichLog).write(
                Text(f"Could not save inference setting; change will not persist: {exc}")
            )


def run_tui(config_path: Optional[Path] = None) -> None:
    from .adapters.ble import _require_ble_supported
    _require_ble_supported()
    GTIApp(load_config(config_path)).run()
