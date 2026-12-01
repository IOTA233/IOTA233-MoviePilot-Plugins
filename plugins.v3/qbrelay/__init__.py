"""
qB逐集接力下载插件（MoviePilot V3）。

面向小磁盘 VPS + PT 大季包 → 网盘（如 115）整理场景（推荐搭配 MP「下载器监控 + 复制(copy)模式」）：
1. 拦截超过体积阈值的多视频文件种子，按自然顺序逐集（或按批次）勾选下载；
2. 配合 MoviePilot 下载器监控（copy 模式），在单集整理入库并打上「已整理」标签后：
   - 先将该集（及字幕）优先级改回 0；
   - 精准删除该集在本地磁盘上的文件以立刻释放空间；
   - 移除「已整理」标签并勾选下一集继续下载；
3. 低速/死种自动轮换：当前活跃接力种子持续低于速度阈值超过设定分钟数时，自动让位排到队尾并立即切换下一个种子；
4. 可选清理非接力小包（单部电影/小剧集整理入库后自动删种及本地文件）；
5. 内置磁盘水位保护，低水位暂停下载同时仍继续清理已整理文件实现空间自愈。
"""

import os
import re
import shutil
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from apscheduler.triggers.interval import IntervalTrigger

from app.schemas import ServiceInfo
from app.schemas.types import EventType, NotificationType
from app.sdk.events import Event, eventmanager
from app.sdk.logging import logger
from app.sdk.plugin import _PluginBase
from app.sdk.services import DownloaderHelper

VIDEO_EXTS = {
    ".mkv", ".mp4", ".ts", ".m2ts", ".avi", ".mov",
    ".wmv", ".flv", ".webm", ".rmvb", ".iso",
}
SUBTITLE_EXTS = {".srt", ".ass", ".ssa", ".sub", ".sup", ".vtt"}
PAUSED_DL_STATES = {"pausedDL", "stoppedDL"}
DOWNLOADING_STATES = {
    "downloading", "stalledDL", "metaDL", "forcedDL",
    "queuedDL", "allocating", "checkingDL",
}
RELAY_TAG = "QB_RELAY"
DONE_TAG = "RELAY_DONE"


def _natural_key(text: str) -> List[Any]:
    return [int(part) if part.isdigit() else part.lower() for part in re.split(r"(\d+)", text)]


def _parse_tags(tags_str: Any) -> Set[str]:
    if not tags_str:
        return set()
    if isinstance(tags_str, (list, tuple, set)):
        return {str(t).strip() for t in tags_str if str(t).strip()}
    return {t.strip() for t in str(tags_str).split(",") if t.strip()}


def _completed_vids_all(ordered: List[int], completed: List[int]) -> List[int]:
    merged = list(completed)
    for vid in ordered:
        if vid not in merged:
            merged.append(vid)
    return merged


def _format_speed(kbps: Optional[float]) -> str:
    if kbps is None or kbps < 0:
        return "-"
    if kbps >= 1024:
        return f"{kbps / 1024:.2f} MB/s"
    return f"{kbps:.0f} KB/s"


class QbRelay(_PluginBase):
    """qBittorrent 逐集接力下载插件（MoviePilot V3）。"""

    plugin_name = "qB逐集接力下载"
    plugin_desc = "面向小盘 VPS 的 PT 大季包逐集接力下载：搭配 MP 复制模式，每集整理上传后自动删本地文件并推进下一集，支持低速/死种自动轮换、小包自动清理与磁盘水位保护。"
    plugin_icon = "Qbittorrent_A.png"
    plugin_version = "1.2.0"
    plugin_author = "IOTA233"
    author_url = "https://github.com/IOTA233"
    project_url = "https://github.com/IOTA233/IOTA233-MoviePilot-Plugins"
    plugin_config_prefix = "qbrelay_"
    plugin_order = 25
    auth_level = 1

    LOG_TAG = "[qB逐集接力] "

    _enabled: bool = False
    _onlyonce: bool = False
    _notify: bool = True
    _downloaders: List[str] = []
    _interval_minutes: int = 2
    _size_threshold_gb: float = 20.0
    _batch_size: int = 1
    _max_active_relays: int = 1
    _only_mp_tag: bool = True
    _mp_tag: str = "MOVIEPILOT"
    _transferred_tag: str = "已整理"
    _delete_transferred_files: bool = True
    _path_mapping: str = "/home/iota:/iota"
    _clean_small_torrents: bool = False
    _after_complete: str = "pause"  # pause | delete_torrent | delete_all
    _auto_resume: bool = True
    _min_free_gb: float = 15.0
    _resume_buffer_gb: float = 10.0
    _disk_check_path: str = "/iota/Downloads"
    _stall_speed_kb: float = 200.0
    _stall_timeout_minutes: int = 10

    _lock = threading.Lock()
    _debounce_timer: Optional[threading.Timer] = None
    _disk_paused: bool = False
    _last_disk_alert_ts: float = 0.0

    def init_plugin(self, config: dict = None):
        self.stop_service()
        if config:
            self._enabled = bool(config.get("enabled", False))
            self._onlyonce = bool(config.get("onlyonce", False))
            self._notify = bool(config.get("notify", True))
            self._downloaders = config.get("downloaders") or []
            self._interval_minutes = max(1, int(config.get("interval_minutes") or 2))
            self._size_threshold_gb = max(1.0, float(config.get("size_threshold_gb") or 20.0))
            self._batch_size = max(1, int(config.get("batch_size") or 1))
            self._max_active_relays = max(1, int(config.get("max_active_relays") or 1))
            self._only_mp_tag = bool(config.get("only_mp_tag", True))
            self._mp_tag = (config.get("mp_tag") or "MOVIEPILOT").strip()
            self._transferred_tag = (config.get("transferred_tag") or "已整理").strip()
            self._delete_transferred_files = bool(config.get("delete_transferred_files", True))
            self._path_mapping = (config.get("path_mapping") if config.get("path_mapping") is not None else "/home/iota:/iota").strip()
            self._clean_small_torrents = bool(config.get("clean_small_torrents", False))
            self._after_complete = config.get("after_complete") or "pause"
            self._auto_resume = bool(config.get("auto_resume", True))
            self._min_free_gb = max(0.0, float(config.get("min_free_gb") if config.get("min_free_gb") is not None else 15.0))
            self._resume_buffer_gb = max(5.0, float(config.get("resume_buffer_gb") or 10.0))
            self._disk_check_path = (config.get("disk_check_path") or "/iota/Downloads").strip()
            self._stall_speed_kb = max(0.0, float(config.get("stall_speed_kb") if config.get("stall_speed_kb") is not None else 200.0))
            self._stall_timeout_minutes = max(1, int(config.get("stall_timeout_minutes") or 10))

        if self._onlyonce:
            logger.info(f"{self.LOG_TAG}收到立即运行指令，开始执行一次巡检")
            self._onlyonce = False
            self.update_config(self._build_current_config())
            self._schedule_debounced_check(delay=1.0)

    def _build_current_config(self) -> Dict[str, Any]:
        return {
            "enabled": self._enabled,
            "onlyonce": False,
            "notify": self._notify,
            "downloaders": self._downloaders,
            "interval_minutes": self._interval_minutes,
            "size_threshold_gb": self._size_threshold_gb,
            "batch_size": self._batch_size,
            "max_active_relays": self._max_active_relays,
            "only_mp_tag": self._only_mp_tag,
            "mp_tag": self._mp_tag,
            "transferred_tag": self._transferred_tag,
            "delete_transferred_files": self._delete_transferred_files,
            "path_mapping": self._path_mapping,
            "clean_small_torrents": self._clean_small_torrents,
            "after_complete": self._after_complete,
            "auto_resume": self._auto_resume,
            "min_free_gb": self._min_free_gb,
            "resume_buffer_gb": self._resume_buffer_gb,
            "disk_check_path": self._disk_check_path,
            "stall_speed_kb": self._stall_speed_kb,
            "stall_timeout_minutes": self._stall_timeout_minutes,
        }

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        if self._enabled:
            return [
                {
                    "id": "QbRelayCheck",
                    "name": "qB逐集接力定时巡检",
                    "trigger": IntervalTrigger(minutes=self._interval_minutes),
                    "func": self.run_relay_check,
                    "kwargs": {},
                }
            ]
        return []

    def stop_service(self):
        if self._debounce_timer:
            try:
                self._debounce_timer.cancel()
            except Exception:
                pass
            self._debounce_timer = None

    # ---- 事件监听 ----

    @eventmanager.register(EventType.DownloadAdded)
    def on_download_added(self, event: Event):
        if not self._enabled:
            return
        logger.debug(f"{self.LOG_TAG}监听到 DownloadAdded 事件，3 秒后触发接力检查")
        self._schedule_debounced_check(delay=3.0)

    @eventmanager.register(EventType.TransferComplete)
    def on_transfer_complete(self, event: Event):
        if not self._enabled:
            return
        logger.debug(f"{self.LOG_TAG}监听到 TransferComplete 事件，2 秒后触发接力推进")
        self._schedule_debounced_check(delay=2.0)

    def _schedule_debounced_check(self, delay: float = 2.0):
        if self._debounce_timer:
            try:
                self._debounce_timer.cancel()
            except Exception:
                pass
        timer = threading.Timer(delay, self.run_relay_check)
        timer.daemon = True
        self._debounce_timer = timer
        timer.start()

    # ---- 下载器、路径映射与磁盘工具 ----

    def _get_qb_services(self) -> Dict[str, ServiceInfo]:
        try:
            all_qb = DownloaderHelper().get_services(type_filter="qbittorrent") or {}
        except Exception as err:
            logger.error(f"{self.LOG_TAG}获取 qBittorrent 下载器列表失败: {err}")
            return {}
        if self._downloaders:
            return {name: svc for name, svc in all_qb.items() if name in self._downloaders and svc.instance}
        return {name: svc for name, svc in all_qb.items() if svc.instance}

    def _get_free_disk_gb(self) -> Optional[float]:
        path = self._disk_check_path or "/"
        if not os.path.exists(path):
            path = "/"
        try:
            usage = shutil.disk_usage(path)
            return round(usage.free / (1024 ** 3), 2)
        except Exception as err:
            logger.warning(f"{self.LOG_TAG}读取磁盘空间失败 ({path}): {err}")
            return None

    def _map_qb_path_to_local(self, qb_path: str) -> str:
        if not qb_path:
            return qb_path
        norm = qb_path.rstrip("/")
        if self._path_mapping:
            for line in self._path_mapping.splitlines():
                line = line.strip()
                if not line or ":" not in line:
                    continue
                src, dst = line.split(":", 1)
                src = src.strip().rstrip("/")
                dst = dst.strip().rstrip("/")
                if src and (norm == src or norm.startswith(src + "/")):
                    return dst + norm[len(src):]
        return qb_path

    def _delete_local_files(self, save_path: str, files: List[Any], target_ids: Set[int]) -> Tuple[int, int]:
        if not self._delete_transferred_files or not save_path or not target_ids:
            return 0, 0

        mapped_save = Path(self._map_qb_path_to_local(save_path))
        deleted_count = 0
        freed_bytes = 0

        for idx, f in enumerate(files):
            fid = int(getattr(f, "index", f.get("index", idx) if isinstance(f, dict) else idx))
            if fid not in target_ids:
                continue
            rel_name = str(getattr(f, "name", f.get("name", "") if isinstance(f, dict) else ""))
            if not rel_name:
                continue

            for candidate_rel in (rel_name, f"{rel_name}.!qB"):
                full_path = mapped_save / candidate_rel
                try:
                    if full_path.is_file():
                        fsize = full_path.stat().st_size
                        full_path.unlink()
                        deleted_count += 1
                        freed_bytes += fsize
                        logger.info(
                            f"{self.LOG_TAG}已删除本地已整理文件: {full_path} ({fsize / (1024 ** 3):.2f} GB)"
                        )
                except Exception as err:
                    logger.warning(f"{self.LOG_TAG}删除本地文件失败 ({full_path}): {err}")

        return deleted_count, freed_bytes

    def _send_notice(self, title: str, text: str):
        if not self._notify:
            return
        try:
            self.post_message(
                mtype=NotificationType.Download,
                title=title,
                text=text,
            )
        except Exception as err:
            logger.warning(f"{self.LOG_TAG}发送通知失败: {err}")

    # ---- 文件分析与优先级辅助 ----

    @staticmethod
    def _extract_video_and_sub_map(files: List[Any]) -> Tuple[List[int], Dict[int, List[int]], List[int]]:
        all_ids: List[int] = []
        videos: List[Tuple[str, int]] = []
        subtitles: List[Tuple[Path, int]] = []

        for idx, f in enumerate(files):
            file_id = int(getattr(f, "index", f.get("index", idx) if isinstance(f, dict) else idx))
            name = str(getattr(f, "name", f.get("name", "") if isinstance(f, dict) else ""))
            size = int(getattr(f, "size", f.get("size", 0) if isinstance(f, dict) else 0))
            all_ids.append(file_id)

            p = Path(name)
            ext = p.suffix.lower()
            if ext in VIDEO_EXTS:
                if "sample" in p.stem.lower() and size < 150 * 1024 * 1024:
                    continue
                videos.append((name, file_id))
            elif ext in SUBTITLE_EXTS:
                subtitles.append((p, file_id))

        videos.sort(key=lambda item: _natural_key(item[0]))
        ordered_video_ids = [vid for _, vid in videos]

        video_to_subs: Dict[int, List[int]] = {vid: [] for vid in ordered_video_ids}
        video_paths = {vid: Path(name) for name, vid in videos}
        for sub_path, sub_id in subtitles:
            for vid, vpath in video_paths.items():
                if sub_path.parent == vpath.parent and sub_path.stem.lower().startswith(vpath.stem.lower()):
                    video_to_subs[vid].append(sub_id)
                    break

        return ordered_video_ids, video_to_subs, all_ids

    @staticmethod
    def _set_batch_priorities(
        qb: Any,
        torrent_hash: str,
        all_ids: List[int],
        enable_ids: List[int],
    ) -> bool:
        enable_set = set(enable_ids)
        disable_ids = [fid for fid in all_ids if fid not in enable_set]
        ok = True
        if disable_ids:
            ok = qb.set_files(torrent_hash=torrent_hash, file_ids=disable_ids, priority=0) and ok
        if enable_ids:
            ok = qb.set_files(torrent_hash=torrent_hash, file_ids=enable_ids, priority=1) and ok
        return ok

    # ---- 核心巡检逻辑（两阶段：状态更新与清理 → 并发与低速轮换调度） ----

    def run_relay_check(self):
        if not self._enabled:
            return
        if not self._lock.acquire(blocking=False):
            logger.debug(f"{self.LOG_TAG}上一次巡检尚未结束，跳过本次触发")
            return
        try:
            self._run_check_impl()
        except Exception as err:
            logger.error(f"{self.LOG_TAG}巡检执行异常: {err}", exc_info=True)
        finally:
            self._lock.release()

    def _run_check_impl(self):
        services = self._get_qb_services()
        if not services:
            logger.debug(f"{self.LOG_TAG}未找到可用的 qBittorrent 下载器实例")
            return

        now_ts = time.time()
        now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # 1. 磁盘水位检查（低水位仅暂停下载，不提前 return，允许继续清理已整理文件自愈）
        free_gb = self._get_free_disk_gb()
        if self._min_free_gb > 0 and free_gb is not None:
            if free_gb < self._min_free_gb:
                logger.warning(
                    f"{self.LOG_TAG}磁盘剩余空间 {free_gb}GB 低于阈值 {self._min_free_gb}GB，暂停所有下载中任务"
                )
                for svc_name, svc in services.items():
                    qb = svc.instance
                    torrents, err = qb.get_torrents()
                    if err or not torrents:
                        continue
                    dl_hashes = [
                        t.hash for t in torrents
                        if getattr(t, "state", "") in DOWNLOADING_STATES
                    ]
                    if dl_hashes:
                        qb.stop_torrents(ids=dl_hashes)
                        logger.info(f"{self.LOG_TAG}[{svc_name}] 已暂停 {len(dl_hashes)} 个下载中任务")
                self._disk_paused = True
                if now_ts - self._last_disk_alert_ts > 1800:
                    self._last_disk_alert_ts = now_ts
                    self._send_notice(
                        "qB逐集接力：磁盘空间不足已暂停",
                        f"检测路径 {self._disk_check_path} 剩余 {free_gb} GB（低于 {self._min_free_gb} GB），"
                        f"已自动暂停下载任务（仍继续清理已整理文件以释放空间），待恢复至 {self._min_free_gb + self._resume_buffer_gb:.1f} GB 后自动恢复。",
                    )
            elif self._disk_paused and free_gb >= (self._min_free_gb + self._resume_buffer_gb):
                logger.info(f"{self.LOG_TAG}磁盘剩余空间已恢复至 {free_gb}GB，解除水位暂停状态")
                self._disk_paused = False

        # 2. 读取持久化状态
        relay_tasks: Dict[str, Dict[str, Any]] = self.get_data("relay_tasks") or {}
        state_changed = False
        existing_hashes: Set[str] = set()
        # 收集所有待调度的活跃/排队接力项：(svc_name, qb, torrent_obj, thash)
        pending_schedule: List[Tuple[str, Any, Any, str]] = []

        # ---- 第一阶段：新季包接管、已整理推进/清理、小包清理 ----
        for svc_name, svc in services.items():
            qb = svc.instance
            torrents, err = qb.get_torrents()
            if err:
                logger.warning(f"{self.LOG_TAG}[{svc_name}] 获取种子列表失败")
                continue

            for t in torrents:
                thash = str(getattr(t, "hash", ""))
                if not thash:
                    continue
                existing_hashes.add(thash)

                tname = str(getattr(t, "name", thash))
                tstate = str(getattr(t, "state", ""))
                tsize = int(getattr(t, "size", 0) or 0)
                tprogress = float(getattr(t, "progress", 0) or 0)
                tdlspeed_kbps = round(float(getattr(t, "dlspeed", 0) or 0) / 1024.0, 1)
                tsave_path = str(getattr(t, "save_path", "") or "")
                tags = _parse_tags(getattr(t, "tags", ""))

                if DONE_TAG in tags:
                    continue

                if self._only_mp_tag and self._mp_tag and self._mp_tag not in tags:
                    continue

                # 情况 A：尚未在接力队列中的种子
                if thash not in relay_tasks:
                    threshold_bytes = int(self._size_threshold_gb * (1024 ** 3))

                    # 小包/单文件整理后自动清理
                    if (
                        self._clean_small_torrents
                        and RELAY_TAG not in tags
                        and self._transferred_tag in tags
                        and tprogress >= 0.999
                    ):
                        files = qb.get_files(tid=thash) or []
                        ordered_vids, _, _ = self._extract_video_and_sub_map(files)
                        if tsize < threshold_bytes or len(ordered_vids) < 2:
                            logger.info(
                                f"{self.LOG_TAG}[{svc_name}] 小包/单文件《{tname}》已整理入库，自动删除种子及本地文件"
                            )
                            qb.delete_torrents(delete_file=True, ids=thash)
                            continue

                    if tsize < threshold_bytes:
                        continue
                    if self._transferred_tag in tags and tprogress >= 0.999:
                        continue

                    files = qb.get_files(tid=thash)
                    if not files:
                        continue
                    ordered_vids, video_to_subs, all_ids = self._extract_video_and_sub_map(files)
                    if len(ordered_vids) < 2:
                        continue

                    first_batch = ordered_vids[:self._batch_size]
                    enable_ids = list(first_batch)
                    for vid in first_batch:
                        enable_ids.extend(video_to_subs.get(vid, []))

                    logger.info(
                        f"{self.LOG_TAG}[{svc_name}] 接管大季包《{tname}》"
                        f"（总 {tsize / (1024 ** 3):.1f}GB，共 {len(ordered_vids)} 集），"
                        f"首批下载 file_ids={first_batch}"
                    )
                    self._set_batch_priorities(qb, thash, all_ids, enable_ids)
                    if RELAY_TAG not in tags:
                        qb.set_torrents_tag(ids=thash, tags=[RELAY_TAG])

                    relay_tasks[thash] = {
                        "downloader": svc_name,
                        "name": tname,
                        "total_videos": len(ordered_vids),
                        "ordered_video_ids": ordered_vids,
                        "active_ids": first_batch,
                        "completed_ids": [],
                        "status": "queued",
                        "low_speed_since": None,
                        "demoted_at": 0.0,
                        "last_speed_kbps": tdlspeed_kbps,
                        "updated_at": now_str,
                    }
                    state_changed = True
                    pending_schedule.append((svc_name, qb, t, thash))
                    continue

                # 情况 B：已在接力队列中的种子
                task = relay_tasks[thash]
                if task.get("status") == "completed":
                    continue

                task["last_speed_kbps"] = tdlspeed_kbps
                ordered_vids = list(task.get("ordered_video_ids") or [])
                active_ids = list(task.get("active_ids") or [])
                completed_ids = list(task.get("completed_ids") or [])

                # 已由 MP 整理完成（带已整理标签）
                if self._transferred_tag and self._transferred_tag in tags:
                    files = qb.get_files(tid=thash)
                    if not files:
                        continue
                    _, video_to_subs, all_ids = self._extract_video_and_sub_map(files)

                    done_file_ids: Set[int] = set(active_ids)
                    for vid in active_ids:
                        done_file_ids.update(video_to_subs.get(vid, []))
                        if vid not in completed_ids:
                            completed_ids.append(vid)

                    remaining = [vid for vid in ordered_vids if vid not in completed_ids]
                    if remaining:
                        next_batch = remaining[:self._batch_size]
                        enable_ids = list(next_batch)
                        for vid in next_batch:
                            enable_ids.extend(video_to_subs.get(vid, []))

                        self._set_batch_priorities(qb, thash, all_ids, enable_ids)
                        del_cnt, freed_b = self._delete_local_files(tsave_path, files, done_file_ids)
                        qb.remove_torrents_tag(ids=thash, tag=self._transferred_tag)

                        logger.info(
                            f"{self.LOG_TAG}[{svc_name}] 《{tname}》已完成 {len(completed_ids)}/{len(ordered_vids)} 集"
                            f"（本地清理 {del_cnt} 文件 / {freed_b / (1024 ** 3):.2f}GB），"
                            f"推进下一批 file_ids={next_batch}"
                        )
                        task.update({
                            "active_ids": next_batch,
                            "completed_ids": completed_ids,
                            "low_speed_since": None,
                            "updated_at": now_str,
                        })
                        state_changed = True
                        pending_schedule.append((svc_name, qb, t, thash))
                    else:
                        qb.set_files(torrent_hash=thash, file_ids=all_ids, priority=0)
                        del_cnt, freed_b = self._delete_local_files(tsave_path, files, done_file_ids)
                        qb.set_torrents_tag(ids=thash, tags=[DONE_TAG])
                        if RELAY_TAG in tags:
                            qb.remove_torrents_tag(ids=thash, tag=RELAY_TAG)

                        logger.info(
                            f"{self.LOG_TAG}[{svc_name}] 《{tname}》全部 {len(ordered_vids)} 集已整理入库！"
                            f"（尾集清理 {del_cnt} 文件 / {freed_b / (1024 ** 3):.2f}GB），执行收尾动作: {self._after_complete}"
                        )

                        if self._after_complete == "pause":
                            qb.stop_torrents(ids=thash)
                        elif self._after_complete == "delete_torrent":
                            qb.delete_torrents(delete_file=False, ids=thash)
                        elif self._after_complete == "delete_all":
                            qb.delete_torrents(delete_file=True, ids=thash)

                        task.update({
                            "active_ids": [],
                            "completed_ids": _completed_vids_all(ordered_vids, completed_ids),
                            "status": "completed",
                            "low_speed_since": None,
                            "last_speed_kbps": 0.0,
                            "updated_at": now_str,
                        })
                        state_changed = True
                        self._send_notice(
                            "qB逐集接力完成",
                            f"《{tname}》全部 {len(ordered_vids)} 集已逐集下载并整理至网盘，已执行收尾动作：{self._after_complete}。",
                        )
                else:
                    pending_schedule.append((svc_name, qb, t, thash))

        # ---- 第二阶段：低速/死种判定 + 并发队列调度 ----
        if not self._disk_paused and pending_schedule:
            has_waiting_candidates = len(pending_schedule) > self._max_active_relays

            # 2.1 检查当前正在下载中的接力种子是否持续低速超时
            if self._stall_speed_kb > 0 and has_waiting_candidates:
                timeout_sec = self._stall_timeout_minutes * 60
                for svc_name, qb, t, thash in pending_schedule:
                    task = relay_tasks[thash]
                    tstate = str(getattr(t, "state", ""))
                    tprogress = float(getattr(t, "progress", 0) or 0)
                    speed_kbps = float(task.get("last_speed_kbps") or 0.0)

                    # 只对正在下载且尚未下完当前集的活跃接力种做低速检测
                    if task.get("status") == "downloading" and tstate in DOWNLOADING_STATES and tprogress < 0.999:
                        if speed_kbps < self._stall_speed_kb:
                            since = task.get("low_speed_since")
                            if not since:
                                task["low_speed_since"] = now_ts
                                state_changed = True
                            elif (now_ts - float(since)) >= timeout_sec:
                                logger.warning(
                                    f"{self.LOG_TAG}[{svc_name}] 《{task.get('name')}》持续低速"
                                    f"（当前 {_format_speed(speed_kbps)} < {self._stall_speed_kb:.0f} KB/s，已持续 {self._stall_timeout_minutes} 分钟），"
                                    f"暂缓让位并切换队列中其他种子"
                                )
                                qb.stop_torrents(ids=thash)
                                task["status"] = "demoted"
                                task["demoted_at"] = now_ts
                                task["low_speed_since"] = None
                                task["updated_at"] = now_str
                                state_changed = True
                        else:
                            if task.get("low_speed_since") is not None:
                                task["low_speed_since"] = None
                                state_changed = True

            # 2.2 按优先级排序：未让位优先 > 最早让位 > 已在下载 > 添加时间
            def _sched_sort_key(item: Tuple[str, Any, Any, str]) -> Tuple[int, float, int, int]:
                _, _, tor, h = item
                tk = relay_tasks[h]
                demoted_at = float(tk.get("demoted_at") or 0.0)
                is_demoted = 1 if demoted_at > 0 else 0
                is_running = 0 if tk.get("status") == "downloading" else 1
                added = int(getattr(tor, "added_on", 0) or 0)
                return (is_demoted, demoted_at, is_running, added)

            pending_schedule.sort(key=_sched_sort_key)

            # 2.3 分配 max_active_relays 个活跃名额
            for idx, (svc_name, qb, t, thash) in enumerate(pending_schedule):
                task = relay_tasks[thash]
                tstate = str(getattr(t, "state", ""))
                tname = str(getattr(t, "name", thash))

                if idx < self._max_active_relays:
                    if self._auto_resume and tstate in PAUSED_DL_STATES:
                        qb.start_torrents(ids=thash)
                        logger.info(f"{self.LOG_TAG}[{svc_name}] 启动/轮换接力种子《{tname}》开始下载")
                    if task.get("status") != "downloading":
                        task["status"] = "downloading"
                        task["low_speed_since"] = None
                        task["updated_at"] = now_str
                        state_changed = True
                else:
                    if tstate in DOWNLOADING_STATES:
                        qb.stop_torrents(ids=thash)
                        logger.info(f"{self.LOG_TAG}[{svc_name}] 并发已满，暂停《{tname}》进入排队")
                    if task.get("status") not in ("queued", "demoted"):
                        task["status"] = "queued"
                        task["low_speed_since"] = None
                        task["updated_at"] = now_str
                        state_changed = True

        # 清理已从 qB 删除的旧任务记录（保留已完成最近 20 条供面板展示）
        stale = [
            h for h, info in relay_tasks.items()
            if h not in existing_hashes and info.get("status") != "completed"
        ]
        for h in stale:
            relay_tasks.pop(h, None)
            state_changed = True

        completed_items = [
            (h, info.get("updated_at", ""))
            for h, info in relay_tasks.items()
            if info.get("status") == "completed"
        ]
        if len(completed_items) > 20:
            completed_items.sort(key=lambda x: x[1])
            for h, _ in completed_items[:-20]:
                relay_tasks.pop(h, None)
                state_changed = True

        if state_changed:
            self.save_data("relay_tasks", relay_tasks)

    # ---- Web UI 配置表单与详情页 ----

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        downloader_options = []
        try:
            svcs = DownloaderHelper().get_services(type_filter="qbittorrent") or {}
            downloader_options = [{"title": name, "value": name} for name in svcs.keys()]
        except Exception:
            pass

        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enabled", "label": "启用插件"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "onlyonce", "label": "立即运行一次"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "notify", "label": "发送通知"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "only_mp_tag", "label": "仅接管MP标签种子"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "delete_transferred_files",
                                            "label": "单集整理后删除本地文件（copy模式必开）",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "clean_small_torrents",
                                            "label": "小包/单部电影整理后自动删种及文件",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "auto_resume",
                                            "label": "空间充足时自动恢复暂停种子",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "downloaders",
                                            "label": "qBittorrent 下载器（留空=全部）",
                                            "multiple": True,
                                            "chips": True,
                                            "clearable": True,
                                            "items": downloader_options,
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VSelect",
                                        "props": {
                                            "model": "after_complete",
                                            "label": "全部集数整理完成后动作",
                                            "items": [
                                                {"title": "暂停保留种子（最安全）", "value": "pause"},
                                                {"title": "删除种子（保留本地残留）", "value": "delete_torrent"},
                                                {"title": "删除种子及残留文件", "value": "delete_all"},
                                            ],
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "size_threshold_gb", "label": "触发接力体积阈值 (GB)", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "batch_size", "label": "每轮同时下载集数", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "max_active_relays", "label": "最大并发接力种子数", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "interval_minutes", "label": "兜底巡检间隔 (分钟)", "type": "number"},
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "stall_speed_kb", "label": "低速轮换阈值 (KB/s, 0禁用)", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "stall_timeout_minutes", "label": "持续低速超时 (分钟)", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "min_free_gb", "label": "磁盘最低保留空间 (GB, 0禁用)", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "path_mapping", "label": "qB→容器路径映射"},
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "请将 MoviePilot 目录配置设为「下载器监控」+「复制 (copy)」模式。活跃接力种子若持续低于「低速轮换阈值」超过「持续低速超时」，会自动让位排到队尾并立即切换其他种子下载。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "onlyonce": False,
            "notify": True,
            "downloaders": [],
            "interval_minutes": 2,
            "size_threshold_gb": 20,
            "batch_size": 1,
            "max_active_relays": 1,
            "only_mp_tag": True,
            "mp_tag": "MOVIEPILOT",
            "transferred_tag": "已整理",
            "delete_transferred_files": True,
            "path_mapping": "/home/iota:/iota",
            "clean_small_torrents": False,
            "after_complete": "pause",
            "auto_resume": True,
            "min_free_gb": 15,
            "resume_buffer_gb": 10,
            "disk_check_path": "/iota/Downloads",
            "stall_speed_kb": 200,
            "stall_timeout_minutes": 10,
        }

    def get_page(self) -> List[dict]:
        relay_tasks: Dict[str, Dict[str, Any]] = self.get_data("relay_tasks") or {}
        free_gb = self._get_free_disk_gb()
        disk_text = f"{free_gb} GB" if free_gb is not None else "未知"
        disk_status = "⚠️ 水位不足已暂停" if self._disk_paused else "✅ 空间正常"

        rows = []
        status_map = {
            "downloading": "下载中",
            "queued": "排队等待",
            "demoted": "低速让位",
            "completed": "已完成",
        }
        sorted_tasks = sorted(
            relay_tasks.values(),
            key=lambda x: (0 if x.get("status") == "downloading" else 1, x.get("updated_at", "")),
            reverse=False,
        )
        for item in sorted_tasks:
            done_cnt = len(item.get("completed_ids") or [])
            total_cnt = int(item.get("total_videos") or 0)
            st = item.get("status", "")
            speed_str = _format_speed(item.get("last_speed_kbps")) if st == "downloading" else "-"
            rows.append({
                "component": "tr",
                "content": [
                    {"component": "td", "text": item.get("name", "")},
                    {"component": "td", "text": f"{done_cnt} / {total_cnt} 集"},
                    {"component": "td", "text": speed_str},
                    {"component": "td", "text": status_map.get(st, st)},
                    {"component": "td", "text": item.get("updated_at", "")},
                ],
            })

        if not rows:
            rows.append({
                "component": "tr",
                "content": [
                    {"component": "td", "props": {"colspan": 5, "class": "text-center"}, "text": "暂无接力中的大季包任务"}
                ],
            })

        return [
            {
                "component": "VRow",
                "content": [
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VAlert",
                                "props": {
                                    "type": "warning" if self._disk_paused else "success",
                                    "variant": "tonal",
                                    "text": f"磁盘状态：{disk_status} ｜ 路径 {self._disk_check_path} 剩余可用：{disk_text}（阈值 {self._min_free_gb} GB ｜ 低速轮换 <{self._stall_speed_kb:.0f} KB/s 持续 {self._stall_timeout_minutes} 分钟）",
                                },
                            }
                        ],
                    },
                    {
                        "component": "VCol",
                        "props": {"cols": 12},
                        "content": [
                            {
                                "component": "VTable",
                                "props": {"hover": True},
                                "content": [
                                    {
                                        "component": "thead",
                                        "content": [
                                            {
                                                "component": "tr",
                                                "content": [
                                                    {"component": "th", "text": "种子名称"},
                                                    {"component": "th", "text": "接力进度"},
                                                    {"component": "th", "text": "实时速度"},
                                                    {"component": "th", "text": "状态"},
                                                    {"component": "th", "text": "更新时间"},
                                                ],
                                            }
                                        ],
                                    },
                                    {"component": "tbody", "content": rows},
                                ],
                            }
                        ],
                    },
                ],
            }
        ]
