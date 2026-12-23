"""Persistent bridge state, QQ forward reservations, secret token, and interaction log."""

from __future__ import annotations

import copy
import json
import math
import os
import secrets
import subprocess
import tempfile
import threading
import uuid
from datetime import datetime
from pathlib import Path


class BridgeStateError(RuntimeError):
    """Stored bridge data cannot be safely read or written."""


def _protect_secret_file(file_path: Path) -> None:
    if os.name != "nt":
        file_path.chmod(0o600)
        return
    try:
        system = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32"
        out = subprocess.check_output(
            [str(system / "whoami.exe"), "/user", "/fo", "csv", "/nh"],
            text=True,
            timeout=8,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        sid = next(
            (part.strip('"') for part in out.strip().split(",") if part.strip('"').startswith("S-1-")),
            "",
        )
        if sid:
            subprocess.run(
                [str(system / "icacls.exe"), str(file_path), "/reset", "/Q"],
                check=False,
                timeout=8,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
            subprocess.run(
                [
                    str(system / "icacls.exe"),
                    str(file_path),
                    "/inheritance:r",
                    "/grant:r",
                    f"*{sid}:(F)",
                    "/Q",
                ],
                check=False,
                timeout=8,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
    except Exception:
        pass


class BridgeStateStore:
    FORWARD_RETENTION_DAYS = 100
    INTERACTION_LIMIT = 500
    ENTRY_BYTE_LIMIT = 32768

    def __init__(self, state_path: Path | str):
        self.path = Path(state_path)
        self.dir = self.path.parent
        self.secret_path = self.dir / "secret.json"
        self.interactions_path = self.dir / "interactions.jsonl"
        self._lock = threading.RLock()
        self.data: dict = {
            "version": 1,
            "target_umo": "",
            "forwards": [],
            "last_error": "",
        }
        self.dir.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            try:
                stored = json.loads(self.path.read_text(encoding="utf-8-sig"))
                if not isinstance(stored, dict):
                    raise ValueError("State root must be an object")
                self.data.update(stored)
                self._validate()
            except (ValueError, TypeError, OSError) as exc:
                raise BridgeStateError("Cannot load bridge state safely") from exc

    def _validate(self) -> None:
        if self.data.get("version") != 1:
            raise ValueError("Unsupported state version")
        if not isinstance(self.data.get("target_umo"), str):
            raise ValueError("Invalid target_umo")
        forwards = self.data.get("forwards")
        if not isinstance(forwards, list):
            raise ValueError("Invalid forwards list")
        ids = set()
        for item in forwards:
            if not isinstance(item, dict):
                raise ValueError("Invalid forward entry")
            fid = item.get("id")
            if not isinstance(fid, str) or not fid or fid in ids:
                raise ValueError("Invalid forward ID")
            ids.add(fid)
            if not isinstance(item.get("bvid"), str) or not item["bvid"]:
                raise ValueError("Invalid forward bvid")
            at = item.get("at")
            if isinstance(at, bool) or not isinstance(at, (int, float)) or not math.isfinite(at):
                raise ValueError("Invalid forward timestamp")
            if item.get("status") not in {"pending", "sent"}:
                raise ValueError("Invalid forward status")

    def _atomic_write(self, path: Path, text: str, *, secret: bool = False) -> None:
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="\n",
                dir=path.parent,
                prefix=f".{path.name}.",
                suffix=".tmp",
                delete=False,
            ) as handle:
                temporary = Path(handle.name)
                if secret:
                    _protect_secret_file(temporary)
                handle.write(text)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temporary, path)
        except OSError as exc:
            raise BridgeStateError("Atomic write failed") from exc
        finally:
            if temporary is not None and temporary.exists():
                temporary.unlink(missing_ok=True)

    def save(self) -> None:
        with self._lock:
            self._validate()
            payload = json.dumps(self.data, ensure_ascii=False, allow_nan=False, indent=2)
            self._atomic_write(self.path, payload + "\n")

    def ensure_or_load_token(self, configured_token: str = "") -> tuple[str, bool]:
        """Return `(active_token, from_config)`. Generates a persistent secret if unconfigured."""
        direct = configured_token.strip()
        if direct:
            return direct, True
        with self._lock:
            if self.secret_path.exists():
                try:
                    raw = json.loads(self.secret_path.read_text(encoding="utf-8-sig"))
                    tok = str(raw.get("auth_token") or "").strip()
                    if len(tok) >= 16:
                        return tok, False
                except Exception:
                    pass
            generated = "wb_" + secrets.token_urlsafe(32)
            self._atomic_write(
                self.secret_path,
                json.dumps({"auth_token": generated}, indent=2) + "\n",
                secret=True,
            )
            return generated, False

    def rotate_generated_token(self) -> str:
        with self._lock:
            generated = "wb_" + secrets.token_urlsafe(32)
            self._atomic_write(
                self.secret_path,
                json.dumps({"auth_token": generated}, indent=2) + "\n",
                secret=True,
            )
            return generated

    def today_forward_count(self, now: datetime) -> int:
        with self._lock:
            return sum(
                datetime.fromtimestamp(item["at"], now.tzinfo).date() == now.date()
                for item in self.data["forwards"]
            )

    def can_forward(
        self,
        bvid: str,
        now: datetime,
        *,
        daily_limit: int = 2,
        dedup_days: int = 30,
        cooldown_minutes: int = 180,
    ) -> bool:
        if not bvid or now.tzinfo is None:
            return False
        if daily_limit <= 0:
            return False
        with self._lock:
            self._validate()
            forwards = self.data["forwards"]
            if self.today_forward_count(now) >= daily_limit:
                return False
            current = now.timestamp()
            for item in forwards:
                elapsed = current - item["at"]
                if elapsed < cooldown_minutes * 60:
                    return False
                if item["bvid"] == bvid and elapsed < dedup_days * 86400:
                    return False
            return True

    def reserve_forward(self, bvid: str, now: datetime) -> str:
        with self._lock:
            original = copy.deepcopy(self.data["forwards"])
            cutoff = now.timestamp() - self.FORWARD_RETENTION_DAYS * 86400
            reservation = uuid.uuid4().hex
            self.data["forwards"] = [item for item in original if item["at"] >= cutoff]
            self.data["forwards"].append(
                {
                    "id": reservation,
                    "bvid": bvid,
                    "at": now.timestamp(),
                    "status": "pending",
                }
            )
            try:
                self.save()
            except Exception:
                self.data["forwards"] = original
                raise
            return reservation

    def finish_forward(self, reservation_id: str, success: bool) -> None:
        if type(success) is not bool:
            raise ValueError("success must be a bool")
        with self._lock:
            original = copy.deepcopy(self.data["forwards"])
            entry = next(
                (item for item in self.data["forwards"] if item["id"] == reservation_id),
                None,
            )
            if entry is None:
                raise KeyError("Unknown forward reservation")
            if entry["status"] == "sent" and not success:
                raise ValueError("Cannot release a confirmed forward")
            if success:
                entry["status"] = "sent"
            else:
                self.data["forwards"] = [
                    item for item in self.data["forwards"] if item["id"] != reservation_id
                ]
            try:
                self.save()
            except Exception:
                self.data["forwards"] = original
                raise

    def append_interaction(self, record: dict) -> None:
        encoded = json.dumps(record, ensure_ascii=False, allow_nan=False)
        if len(encoded.encode("utf-8")) > self.ENTRY_BYTE_LIMIT:
            raise ValueError("Interaction entry exceeds 32 KiB")
        with self._lock:
            entries = self.recent_interactions(self.INTERACTION_LIMIT - 1)
            entries.append(record)
            payload = "".join(
                json.dumps(item, ensure_ascii=False, allow_nan=False) + "\n" for item in entries
            )
            self._atomic_write(self.interactions_path, payload)

    def recent_interactions(self, limit: int = 5) -> list[dict]:
        if limit <= 0 or not self.interactions_path.exists():
            return []
        with self._lock:
            lines = self.interactions_path.read_text(encoding="utf-8-sig").splitlines()
            out = []
            for line in lines:
                if not line.strip():
                    continue
                item = json.loads(line)
                if isinstance(item, dict):
                    out.append(item)
            return out[-limit:]
