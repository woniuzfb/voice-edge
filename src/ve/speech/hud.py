from __future__ import annotations

from typing import (
    Optional,
)
import json
import os
import subprocess
import tempfile
import threading
import time

from ve.core.config import (
    _cleanup_started,
    _hud_log,
)

HUD_SCRIPT = """
import Cocoa
import Foundation
import Darwin

class HUDWindow: NSObject {
    var window: NSWindow!
    var titleLabel: NSTextField!
    var questionLabel: NSTextField!
    var statusLabel: NSTextField!
    var hintLabel: NSTextField!

    func show(status: String, title: String, question: String) {
        if window == nil {
            createWindow()
        }

        titleLabel.stringValue = title
        questionLabel.stringValue = question
        statusLabel.stringValue = status

        if status == "reading" {
            statusLabel.textColor = NSColor.systemBlue
            hintLabel.stringValue = "🔊 Reading question aloud..."
        } else if status == "recording" {
            statusLabel.textColor = NSColor.systemRed
            hintLabel.stringValue = "🔴 Recording... Enter=stop, ESC=skip, 2xESC=cancel all"
        } else if status == "transcribing" {
            statusLabel.textColor = NSColor.systemOrange
            hintLabel.stringValue = "📝 Transcribing..."
        } else if status == "correcting" {
            statusLabel.textColor = NSColor.systemYellow
            hintLabel.stringValue = "🔧 Correcting..."
        } else if status == "answer" {
            statusLabel.textColor = NSColor.systemGreen
            hintLabel.stringValue = "✅ Answer recorded"
        } else if status == "skipped" {
            statusLabel.textColor = NSColor.systemGray
            hintLabel.stringValue = "⏭️ Skipped"
        } else if status == "cancelled_all" {
            statusLabel.textColor = NSColor.systemRed
            hintLabel.stringValue = "❌ All questions cancelled"
        } else if status == "speaking" {
            statusLabel.textColor = NSColor.systemBlue
            hintLabel.stringValue = "🔊 Speaking... 2xESC to stop"
        } else if status == "speaking_stopped" {
            statusLabel.textColor = NSColor.systemOrange
            hintLabel.stringValue = "⏹️ Speech stopped"
        } else if status == "dictation_recording" {
            statusLabel.textColor = NSColor.systemRed
            hintLabel.stringValue = "🔴 Dictation... Enter=stop, Esc=cancel"
        } else if status == "dictation_processing" {
            statusLabel.textColor = NSColor.systemOrange
            hintLabel.stringValue = "⚙️ Transcribing & correcting..."
        } else if status == "dictation_done" {
            statusLabel.textColor = NSColor.systemGreen
            hintLabel.stringValue = "✅ Text inserted at cursor"
        } else if status == "dictation_cancelled" {
            statusLabel.textColor = NSColor.systemGray
            hintLabel.stringValue = "❌ Dictation cancelled"
        } else if status == "dictation_error" {
            statusLabel.textColor = NSColor.systemRed
            hintLabel.stringValue = "⚠️ Error: no audio device"
        } else if status == "dictation_nospeech" {
            statusLabel.textColor = NSColor.systemOrange
            hintLabel.stringValue = "⚠️ No speech detected"
        } else if status == "voice_listen" {
            statusLabel.textColor = NSColor.systemBlue
            hintLabel.stringValue = "🎙️ 语音助手待命… 说出唤醒词"
        } else if status == "voice_paused" {
            statusLabel.textColor = NSColor.systemGray
            hintLabel.stringValue = "⏸️ 语音助手已暂停（双击右⌘恢复）"
        } else if status == "voice_wake" {
            statusLabel.textColor = NSColor.systemGreen
            hintLabel.stringValue = "🟢 已唤醒，请说话…"
        } else if status == "voice_nospeech" {
            statusLabel.textColor = NSColor.systemOrange
            hintLabel.stringValue = "⚠️ 没有听清"
        }

        window.orderFrontRegardless()
    }

    func createWindow() {
        let screen = NSScreen.main!
        let screenFrame = screen.visibleFrame
        let w: CGFloat = 600
        let h: CGFloat = 260
        let x = screenFrame.midX - w / 2
        let y = screenFrame.minY + 50

        window = NSWindow(
            contentRect: NSRect(x: x, y: y, width: w, height: h),
            styleMask: [.borderless, .nonactivatingPanel],
            backing: .buffered,
            defer: false
        )
        window.isOpaque = false
        window.alphaValue = 0.92
        window.backgroundColor = NSColor(calibratedRed: 0.08, green: 0.08, blue: 0.15, alpha: 0.92)
        window.level = .floating
        window.collectionBehavior = [.canJoinAllSpaces, .stationary, .transient]
        window.hasShadow = true

        let contentView = NSView(frame: NSRect(x: 0, y: 0, width: w, height: h))
        contentView.wantsLayer = true
        contentView.layer?.cornerRadius = 18
        contentView.layer?.masksToBounds = true

        titleLabel = NSTextField(labelWithString: "")
        titleLabel.frame = NSRect(x: 30, y: h - 55, width: w - 60, height: 30)
        titleLabel.font = NSFont.boldSystemFont(ofSize: 22)
        titleLabel.textColor = NSColor.white
        contentView.addSubview(titleLabel)

        questionLabel = NSTextField(labelWithString: "")
        questionLabel.frame = NSRect(x: 30, y: 70, width: w - 60, height: 100)
        questionLabel.font = NSFont.systemFont(ofSize: 19)
        questionLabel.textColor = NSColor(calibratedRed: 0.85, green: 0.88, blue: 1.0, alpha: 1.0)
        questionLabel.lineBreakMode = .byWordWrapping
        questionLabel.maximumNumberOfLines = 0
        contentView.addSubview(questionLabel)

        statusLabel = NSTextField(labelWithString: "")
        statusLabel.frame = NSRect(x: 30, y: 40, width: w - 60, height: 24)
        statusLabel.font = NSFont.systemFont(ofSize: 15)
        contentView.addSubview(statusLabel)

        hintLabel = NSTextField(labelWithString: "")
        hintLabel.frame = NSRect(x: 30, y: 12, width: w - 60, height: 22)
        hintLabel.font = NSFont.systemFont(ofSize: 13)
        hintLabel.textColor = NSColor.systemGray
        contentView.addSubview(hintLabel)

        window.contentView = contentView
    }

    func hide() {
        window?.orderOut(nil)
    }

    func close() {
        window?.close()
        window = nil
        NSApp.terminate(nil)
    }
}

var hud: HUDWindow!
var statusFile = {status_file_literal}
let parentPID = getppid()
var running = true

func watchStatusFile() {
    DispatchQueue.global().async {
        var lastMod: Date?
        while running {
            if getppid() != parentPID || getppid() == 1 {
                running = false
                DispatchQueue.main.async {
                    hud.close()
                }
                break
            }

            if let attrs = try? FileManager.default.attributesOfItem(atPath: statusFile),
               let modDate = attrs[.modificationDate] as? Date {
                if lastMod == nil || modDate != lastMod! {
                    lastMod = modDate
                    if let content = try? String(contentsOfFile: statusFile, encoding: .utf8) {
                        if content.hasPrefix("CLOSE") {
                            running = false

                            DispatchQueue.main.async {
                                hud.close()
                            }

                            break
                        }

                        if content.hasPrefix("HIDE") {
                            DispatchQueue.main.async {
                                hud.hide()
                            }

                            Thread.sleep(forTimeInterval: 0.05)
                            continue
                        }

                        let parts = content.components(separatedBy: "|||")

                        if parts.count >= 3 {
                            DispatchQueue.main.async {
                                hud.show(
                                    status: parts[0].trimmingCharacters(in: .whitespacesAndNewlines),
                                    title: parts[1].trimmingCharacters(in: .whitespacesAndNewlines),
                                    question: parts[2].trimmingCharacters(in: .whitespacesAndNewlines)
                                )
                            }
                        }
                    }
                }
            }
            Thread.sleep(forTimeInterval: 0.05)
        }
    }
}

let app = NSApplication.shared
app.setActivationPolicy(.accessory)
hud = HUDWindow()
watchStatusFile()
app.run()
"""


class NativeHUD:
    def __init__(self):
        self.process = None
        self._lock = threading.RLock()

        self.temp_dir = tempfile.mkdtemp(prefix=f"voice-edge-hud-{os.getpid()}-")
        self.status_file = os.path.join(
            self.temp_dir,
            "status.txt",
        )
        self.swift_path = os.path.join(
            self.temp_dir,
            "hud.swift",
        )

        # 清理上一次异常退出可能遗留的状态文件。
        with self._lock:
            self._remove_file_locked(self.status_file)
            self._remove_file_locked(self.status_file + ".tmp")

    def _remove_file_locked(self, path: str) -> None:
        """
        删除临时文件。

        调用者必须持有 self._lock。
        """
        try:
            if os.path.exists(path):
                os.remove(path)
        except Exception as exc:
            _hud_log.debug(
                "Failed removing HUD temporary file %s: %s",
                path,
                exc,
            )

    def _is_hud_running_locked(self) -> bool:
        """
        检查 Swift HUD 子进程是否仍在运行。

        调用者必须持有 self._lock。
        """
        return self.process is not None and self.process.poll() is None

    def _is_hud_running(self) -> bool:
        """
        线程安全地检查 HUD 是否仍在运行。
        """
        with self._lock:
            return self._is_hud_running_locked()

    def _terminate_process_locked(self) -> None:
        """
        终止并回收当前 Swift HUD 子进程。

        调用者必须持有 self._lock。
        """
        process = self.process
        self.process = None

        if process is None:
            return

        try:
            return_code = process.poll()

            if return_code is None:
                process.terminate()

                try:
                    process.wait(timeout=1.0)
                except subprocess.TimeoutExpired:
                    _hud_log.warning(
                        "HUD process did not terminate in time; killing it"
                    )

                    process.kill()

                    try:
                        process.wait(timeout=1.0)
                    except subprocess.TimeoutExpired:
                        _hud_log.warning(
                            "HUD process did not exit after kill; "
                            "starting background reaper"
                        )

                        def _reap_hud_process():
                            try:
                                process.wait()
                            except Exception:
                                _hud_log.debug(
                                    "HUD background reaper failed",
                                    exc_info=True,
                                )

                        threading.Thread(
                            target=_reap_hud_process,
                            name=f"HUDReaper-{process.pid}",
                            daemon=True,
                        ).start()
            else:
                # 即使进程已经退出，也调用 wait() 回收它，
                # 防止留下 zombie process。
                try:
                    process.wait(timeout=0)
                except Exception:
                    pass

        except ProcessLookupError:
            # 进程已经由系统或其他路径回收。
            pass

        except Exception as exc:
            _hud_log.warning(
                "Failed terminating HUD process: %s",
                exc,
            )

            # terminate() 发生异常时，最后再尝试一次 kill()。
            try:
                if process.poll() is None:
                    process.kill()
                    process.wait(timeout=1.0)
            except Exception:
                pass

    def _atomic_write_locked(
        self,
        content: str,
        *,
        force_mtime: bool = True,
    ) -> None:
        """
        原子写入 HUD 状态文件。

        调用者必须持有 self._lock。
        """
        tmp_file = self.status_file + ".tmp"

        try:
            with open(tmp_file, "w", encoding="utf-8") as file:
                file.write(content)
                file.flush()
                os.fsync(file.fileno())

            os.replace(tmp_file, self.status_file)

            if force_mtime:
                # os.replace() has already committed the new content. Failure
                # to force mtime must not tear down a healthy HUD channel.
                try:
                    now = time.time()
                    os.utime(
                        self.status_file,
                        (now, now),
                    )
                except OSError:
                    _hud_log.debug(
                        "Failed forcing HUD status mtime",
                        exc_info=True,
                    )

        except Exception:
            # 如果异常发生在 os.replace() 之前，清理残留 .tmp。
            self._remove_file_locked(tmp_file)
            raise

    def _start_hud_locked(self) -> tuple[bool, Optional[subprocess.Popen]]:
        """Ensure a HUD process exists; return (running, newly_started)."""
        if self._is_hud_running_locked():
            return True, None

        if self.process is not None:
            return_code = self.process.poll()
            _hud_log.warning(
                "HUD process exited with code %s; restarting",
                return_code,
            )
            self._terminate_process_locked()

        self._remove_file_locked(self.status_file)
        self._remove_file_locked(self.status_file + ".tmp")

        if _cleanup_started.is_set():
            return False, None

        swift_script = HUD_SCRIPT.replace(
            "{status_file_literal}",
            json.dumps(self.status_file),
        )

        try:
            with open(self.swift_path, "w", encoding="utf-8") as file:
                file.write(swift_script)
                file.flush()
                os.fsync(file.fileno())

            process = subprocess.Popen(
                ["swift", self.swift_path],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.process = process
            return True, process

        except Exception as exc:
            _hud_log.warning("Failed to start HUD: %s", exc)
            self._terminate_process_locked()
            return False, None

    def _wait_for_started_hud(
        self,
        process: subprocess.Popen,
        timeout: float = 0.5,
    ) -> bool:
        """Wait outside self._lock, then revalidate the startup candidate."""
        deadline = time.monotonic() + max(0.0, timeout)
        while time.monotonic() < deadline:
            if process.poll() is not None:
                break
            if _cleanup_started.is_set():
                break
            time.sleep(0.02)

        with self._lock:
            if self.process is not process:
                return self._is_hud_running_locked()
            if _cleanup_started.is_set():
                self._terminate_process_locked()
                return False
            return_code = process.poll()
            if return_code is not None:
                _hud_log.warning(
                    "HUD process exited during startup with code %s",
                    return_code,
                )
                self._terminate_process_locked()
                return False
            return True

    def _start_hud(self) -> bool:
        """Thread-safe HUD startup without sleeping while holding the lock."""
        with self._lock:
            running, started = self._start_hud_locked()
        if not running:
            return False
        if started is not None:
            return self._wait_for_started_hud(started)
        return True

    def show(
        self,
        status: str,
        title: str,
        question: str = "",
    ) -> None:
        """Display or update HUD content."""
        content = f"{status.strip()}|||{title.strip()}|||{question.strip()}"

        if _cleanup_started.is_set():
            return

        with self._lock:
            if _cleanup_started.is_set():
                return
            running, started = self._start_hud_locked()

        if not running:
            _hud_log.warning(
                "HUD update skipped because HUD process could not be started"
            )
            return
        if started is not None and not self._wait_for_started_hud(started):
            _hud_log.warning(
                "HUD update skipped because HUD process failed during startup"
            )
            return

        with self._lock:
            if _cleanup_started.is_set():
                return
            if not self._is_hud_running_locked():
                _hud_log.warning("HUD update skipped because HUD process exited")
                return
            try:
                self._atomic_write_locked(content)
            except Exception as exc:
                _hud_log.error("Failed writing to HUD channel: %s", exc)
                self._close_locked(notify=False)

    def hide_visual_only(self) -> None:
        """
        仅隐藏 HUD 窗口，不终止 Swift HUD 子进程。

        HUD 进程保持运行，后续 show() 可以直接更新并重新显示，
        避免每次 dictation 结束后重新编译和启动 Swift helper。
        """
        if _cleanup_started.is_set():
            return

        with self._lock:
            if _cleanup_started.is_set():
                return
            running = self._is_hud_running_locked()

            # _app_log.info(
            #     "[HUD] hide_visual_only: running=%s pid=%s",
            #     running,
            #     (
            #         self.process.pid
            #         if self.process is not None
            #         else None
            #     ),
            # )

            if not running:
                return

            try:
                self._atomic_write_locked("HIDE")

                # _app_log.info(
                #     "[HUD] HIDE written to %s",
                #     self.status_file,
                # )

            except Exception as exc:
                _hud_log.error(
                    "Failed hiding HUD: %s",
                    exc,
                )

                # HIDE 写入失败时，HUD 可能仍停留在屏幕上。
                # 直接终止 helper，确保旧窗口消失；
                # 下一次 show() 会正常重新启动。
                self._close_locked(notify=False)

    def _close_locked(
        self,
        *,
        notify: bool = True,
    ) -> None:
        """
        在持有 self._lock 的情况下关闭 HUD。

        notify=True:
            先通过状态文件向 Swift HUD 写入 CLOSE，
            给 HUD 一个自行关闭窗口的机会。

        notify=False:
            不再写状态文件，直接终止子进程。
            主要用于状态文件写入已经失败的异常路径。

        调用者必须持有 self._lock。
        """
        process_running = self._is_hud_running_locked()

        if notify and process_running:
            try:
                self._atomic_write_locked("CLOSE")

            except Exception as exc:
                _hud_log.debug(
                    "Failed sending CLOSE to HUD: %s",
                    exc,
                )

            # Prefer graceful CLOSE-driven termination over a fixed sleep.
            process = self.process
            if process is not None:
                try:
                    process.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    pass
                except Exception:
                    _hud_log.debug(
                        "Failed waiting for graceful HUD close",
                        exc_info=True,
                    )

        self._terminate_process_locked()

        self._remove_file_locked(self.status_file)
        self._remove_file_locked(self.status_file + ".tmp")
        self._remove_file_locked(self.swift_path)
        try:
            os.rmdir(self.temp_dir)
        except FileNotFoundError:
            pass
        except OSError:
            _hud_log.debug(
                "HUD temporary directory not empty: %s",
                self.temp_dir,
            )

    def close(self) -> None:
        """
        线程安全地关闭 Swift HUD 子进程并清理临时文件。
        """
        with self._lock:
            self._close_locked(notify=True)


hud = NativeHUD()
