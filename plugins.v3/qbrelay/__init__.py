"""
qB逐集接力下载插件（MoviePilot V3）。

面向小磁盘 VPS + PT 大季包 → 网盘（如 115）整理场景（推荐搭配 MP「下载器监控 + 复制(copy)模式」）：
1. 拦截超过体积阈值的多视频文件种子，按自然顺序逐集（或按批次）勾选下载；
2. 配合 MoviePilot 下载器监控（copy 模式），在单集整理入库并打上「已整理」标签后：
   - 先将该集（及字幕）优先级改回 0；
   - 精准删除该集在本地磁盘上的文件以立刻释放空间；
   - 移除「已整理」标签并勾选下一集继续下载；
3. 低速自动轮换：当前活跃接力种子持续低于速度阈值超过设定分钟数时，自动让位排到队尾并立即切换下一个种子；
4. 死种自动换源重下：累计低速/死种超过死种超时后，自动搜索同剧同季且做种数更高的健康新源，确认新种推送成功后再删除旧死种；
5. 可选清理非接力小包，内置磁盘水位保护（低水位仍继续清理已整理文件实现空间自愈）。
"""

import os
import re
import shutil
import sqlite3
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import requests
from apscheduler.triggers.interval import IntervalTrigger

from app.schemas import ServiceInfo
from app.schemas.types import EventType, NotificationType
from app.sdk.config import settings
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
# 明确属于 115/网盘/网络临时异常的关键词（最高优先级判定为可自动重试，防止被其他文案误过滤）
TRANSIENT_RETRYABLE_TRANSFER_ERRORS = (
    "【115】",
    "proapi.115.com",
    "网络错误",
    "请求失败",
    "接口错误",
    "无法确认文件状态",
    "无法确认目标文件状态",
    "检索出错",
    "timed out",
    "timeout",
    "超时",
    "风控",
    "unknown",
    "连接失败",
    "connection",
    "502",
    "503",
    "504",
    "429",
)
# 不应自动重试的永久性整理失败关键词（如文件已存在、无法识别等）
NON_RETRYABLE_TRANSFER_ERRORS = (
    "媒体库存在同名文件",
    "未识别到媒体信息",
    "文件已存在",
    "不支持的文件",
    "源文件不存在",
    "源目录不存在",
    "路径不存在",
)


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


def _norm_title(title: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", (title or "").lower())


class QbRelay(_PluginBase):
    """qBittorrent 逐集接力下载插件（MoviePilot V3）。"""

    plugin_name = "qB逐集接力下载"
    plugin_desc = "面向小盘 VPS 的 PT 大季包逐集接力下载：搭配 MP 复制模式，每集整理上传后自动删本地文件并推进下一集，支持低速自动轮换、死种自动换源重下、失败整理定时重试、小包自动清理与磁盘水位保护。"
    plugin_icon = "Qbittorrent_A.png"
    plugin_version = "1.5.1"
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
    _dead_replace_enabled: bool = True
    _dead_timeout_minutes: int = 60
    _dead_max_retries: int = 2
    _auto_retry_transfer: bool = True
    _transfer_retry_interval_minutes: int = 30
    _transfer_retry_max_count: int = 6

    _lock = threading.Lock()
    _debounce_timer: Optional[threading.Timer] = None
    _disk_paused: bool = False
    _disk_alert_sent: bool = False
    _unverified_warned: Set[str] = set()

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
            self._dead_replace_enabled = bool(config.get("dead_replace_enabled", True))
            self._dead_timeout_minutes = max(10, int(config.get("dead_timeout_minutes") or 60))
            self._dead_max_retries = max(1, int(config.get("dead_max_retries") or 2))
            self._auto_retry_transfer = bool(config.get("auto_retry_transfer", True))
            self._transfer_retry_interval_minutes = max(5, int(config.get("transfer_retry_interval_minutes") or 30))
            self._transfer_retry_max_count = max(1, int(config.get("transfer_retry_max_count") or 6))

        # 从持久化状态恢复磁盘暂停标志，避免容器重启后丢失恢复记录
        try:
            disk_state = self.get_data("disk_guard_state") or {}
            self._disk_paused = bool(disk_state.get("paused", False))
            self._disk_alert_sent = bool(disk_state.get("alert_sent", False))
        except Exception:
            pass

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
            "dead_replace_enabled": self._dead_replace_enabled,
            "dead_timeout_minutes": self._dead_timeout_minutes,
            "dead_max_retries": self._dead_max_retries,
            "auto_retry_transfer": self._auto_retry_transfer,
            "transfer_retry_interval_minutes": self._transfer_retry_interval_minutes,
            "transfer_retry_max_count": self._transfer_retry_max_count,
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

    # ---- 下载器、路径映射、磁盘与死种换源工具 ----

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

    def _lookup_download_history(self, download_hash: str) -> Optional[Dict[str, Any]]:
        """从 MoviePilot 本地 SQLite 查询原种子的媒体信息（只读）。"""
        db_path = Path(settings.CONFIG_PATH) / "user.db"
        if not db_path.exists():
            return None
        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            cur = conn.cursor()
            cur.execute(
                "SELECT title, year, seasons, media_id, media_source, type, torrent_name "
                "FROM downloadhistory WHERE download_hash = ? ORDER BY id DESC LIMIT 1",
                (download_hash,),
            )
            row = cur.fetchone()
            conn.close()
            if not row:
                return None
            return {
                "title": row[0] or "",
                "year": row[1] or "",
                "seasons": row[2] or "",
                "media_id": str(row[3] or ""),
                "media_source": row[4] or "tmdb",
                "type": row[5] or "电视剧",
                "torrent_name": row[6] or "",
            }
        except Exception as err:
            logger.warning(f"{self.LOG_TAG}查询 downloadhistory 失败 ({download_hash}): {err}")
            return None

    def _try_replace_dead_torrent(
        self,
        svc_name: str,
        qb: Any,
        thash: str,
        tname: str,
        tsize: int,
    ) -> bool:
        """
        尝试为死种自动搜索同剧同季的高做种新源并推送下载。
        只有在新种确认推送成功后，才删除旧死种；返回 True 表示已成功换源。
        """
        hist = self._lookup_download_history(thash)
        if not hist or not hist.get("media_id"):
            logger.warning(f"{self.LOG_TAG}《{tname}》未在下载历史找到 TMDB 媒体信息，跳过自动换源")
            return False

        media_key = f"{hist['media_source']}:{hist['media_id']}:{hist['seasons']}"
        replace_hist: Dict[str, Dict[str, Any]] = self.get_data("dead_replace_history") or {}
        rec = replace_hist.get(media_key) or {"count": 0, "bad_titles": [], "last_try": 0.0}

        now_ts = time.time()
        # 冷却保护：同一部剧至少间隔 30 分钟才允许再次搜站换源
        if now_ts - float(rec.get("last_try") or 0.0) < 1800:
            return False

        if int(rec.get("count") or 0) >= self._dead_max_retries:
            logger.warning(
                f"{self.LOG_TAG}《{hist['title']} {hist['seasons']}》已达到最大自动换源次数 ({self._dead_max_retries})，不再自动换源"
            )
            return False

        bad_norms = set(rec.get("bad_titles") or [])
        bad_norms.add(_norm_title(tname))
        if hist.get("torrent_name"):
            bad_norms.add(_norm_title(hist["torrent_name"]))

        rec["bad_titles"] = list(bad_norms)
        rec["last_try"] = now_ts
        replace_hist[media_key] = rec
        self.save_data("dead_replace_history", replace_hist)

        port = getattr(settings, "PORT", 3001) or 3001
        api_token = getattr(settings, "API_TOKEN", "") or ""
        if not api_token:
            logger.warning(f"{self.LOG_TAG}未读取到 API_TOKEN，无法调用本地换源接口")
            return False

        base = f"http://127.0.0.1:{port}/api/v1"
        params = {"apikey": api_token}

        try:
            # 1. 拉取媒体信息
            mr = requests.get(
                f"{base}/media/{hist['media_id']}",
                params={**params, "media_source": hist["media_source"], "type_name": hist["type"]},
                timeout=25,
            )
            mresp = mr.json()
            media_info = mresp.get("data", mresp) if isinstance(mresp, dict) else mresp
            if not isinstance(media_info, dict) or not media_info.get("title"):
                logger.warning(f"{self.LOG_TAG}获取媒体信息失败 ({media_key})")
                return False

            # 2. 构造搜索关键词（尽量保持原分辨率，优先 2160p）
            want_4k = ("2160p" in tname.lower()) or ("4k" in tname.lower())
            season_str = hist.get("seasons") or ""
            kw_parts = [media_info.get("original_title") or hist["title"]]
            if season_str:
                kw_parts.append(season_str)
            if want_4k:
                kw_parts.append("2160p")
            keyword = " ".join(p for p in kw_parts if p)

            logger.info(f"{self.LOG_TAG}《{tname}》触发死种换源，开始搜索新种：{keyword}")
            sr = requests.get(f"{base}/search/title", params={**params, "keyword": keyword}, timeout=90)
            sresp = sr.json()
            items = sresp.get("data", sresp) if isinstance(sresp, dict) else sresp
            if not isinstance(items, list) or not items:
                logger.warning(f"{self.LOG_TAG}死种换源未搜索到结果：{keyword}")
                return False

            # 3. 筛选健康整季包（排除已知死种，要求 seeders >= 1，优先匹配季号与分辨率、按做种数降序）
            min_pack_bytes = max(int(10 * (1024 ** 3)), int(tsize * 0.4))
            candidates = []
            for it in items:
                ti = it.get("torrent_info") or {}
                title = str(ti.get("title") or "")
                if not title or _norm_title(title) in bad_norms:
                    continue
                seeders = int(ti.get("seeders") or 0)
                size_b = int(ti.get("size") or 0)
                if seeders < 1 or size_b < min_pack_bytes:
                    continue
                if season_str and season_str.lower() not in title.lower():
                    continue
                is_4k = ("2160p" in title.lower()) or ("4k" in title.lower())
                res_match = 0 if (is_4k == want_4k) else 1
                candidates.append((res_match, -seeders, -size_b, ti))

            if not candidates:
                logger.warning(f"{self.LOG_TAG}《{tname}》未找到有做种人的可用替代季包，暂保留原种")
                return False

            candidates.sort(key=lambda x: (x[0], x[1], x[2]))
            best_ti = candidates[0][3]
            best_title = best_ti.get("title") or ""
            best_site = best_ti.get("site_name") or ""
            best_seeders = int(best_ti.get("seeders") or 0)

            # 4. 推送新种下载
            dl_res = requests.post(
                f"{base}/download/",
                params=params,
                json={"media_in": media_info, "torrent_in": best_ti},
                timeout=30,
            )
            dl_body = dl_res.json() if dl_res.status_code == 200 else {}
            new_dl_id = (dl_body.get("data") or {}).get("download_id") if isinstance(dl_body, dict) else None
            if not dl_body.get("success") or not new_dl_id:
                logger.warning(f"{self.LOG_TAG}死种换源推送新种失败: {dl_res.status_code} {dl_res.text[:160]}")
                return False

            # 5. 新种确认推送成功后，再删除旧死种并释放残留碎片
            qb.delete_torrents(delete_file=True, ids=thash)
            rec["count"] = int(rec.get("count") or 0) + 1
            replace_hist[media_key] = rec
            self.save_data("dead_replace_history", replace_hist)

            logger.info(
                f"{self.LOG_TAG}[{svc_name}] 死种换源成功！已删除死种《{tname}》，"
                f"切换新源：[{best_site}] {best_title}（做种数={best_seeders}，新hash={new_dl_id}）"
            )
            self._send_notice(
                "qB逐集接力：死种已自动换源",
                f"原种子《{tname}》持续低速/无种超过 {self._dead_timeout_minutes} 分钟，已自动删除并切换新源：\n"
                f"[{best_site}] {best_title}（做种数：{best_seeders}）",
            )
            return True
        except Exception as err:
            logger.error(f"{self.LOG_TAG}死种自动换源异常 ({tname}): {err}")
            return False

    @staticmethod
    def _is_retryable_transfer_error(err_msg: str) -> bool:
        """判断整理错误信息是否属于可自动重试的临时性异常（如 115 风控/网络波动）。"""
        text = str(err_msg or "").strip()
        if not text:
            return True
        low = text.lower()
        # 优先判定 115/网络/超时等瞬态错误为可重试，避免被“已跳过整理”等保护文案误杀
        for kw in TRANSIENT_RETRYABLE_TRANSFER_ERRORS:
            if kw.lower() in low:
                return True
        for kw in NON_RETRYABLE_TRANSFER_ERRORS:
            if kw in text:
                return False
        return True

    def _verify_files_transferred_ok(
        self,
        save_path: str,
        files: List[Any],
        target_video_ids: List[int],
    ) -> Tuple[bool, str]:
        """
        删除本地文件或删种前的真值安全校验：
        核查 MoviePilot user.db，确保所有目标视频文件：
        1. 在 transferpending 中不存在未终结/失败/待复核记录；
        2. 在 transferhistory 中最新一条整理记录为 status=1（确认成功入库）。
        防止 MP 整理失败后仍打上「已整理」标签导致误删未入库片源。
        """
        if not save_path or not target_video_ids:
            return False, "缺少路径或视频文件列表"

        db_path = Path(settings.CONFIG_PATH) / "user.db"
        if not db_path.exists():
            return False, "未找到 MoviePilot 数据库 user.db，拒绝盲删"

        mapped_save = Path(self._map_qb_path_to_local(save_path))
        target_set = set(target_video_ids)
        check_paths: List[str] = []
        for idx, f in enumerate(files):
            fid = int(getattr(f, "index", f.get("index", idx) if isinstance(f, dict) else idx))
            if fid not in target_set:
                continue
            rel_name = str(getattr(f, "name", f.get("name", "") if isinstance(f, dict) else ""))
            if rel_name:
                check_paths.append(str(mapped_save / rel_name))

        if not check_paths:
            return False, "未解析到目标视频文件路径"

        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            cur = conn.cursor()
            for src_path in check_paths:
                # 1. 检查 transferpending 是否有正在处理、等待重试、人工复核或失败的任务
                cur.execute(
                    "SELECT execution_state, last_error FROM transferpending "
                    "WHERE src_path = ? AND execution_state IN ('failed', 'manual_review', 'running', 'retry_wait', 'not_started') "
                    "ORDER BY id DESC LIMIT 1",
                    (src_path,),
                )
                pend = cur.fetchone()
                if pend:
                    conn.close()
                    return False, f"整理队列存在未完成/失败任务 ({pend[0]}): {os.path.basename(src_path)}"

                # 2. 检查 transferhistory 最新一条记录必须为 status = 1（成功）
                cur.execute(
                    "SELECT status, errmsg FROM transferhistory "
                    "WHERE src = ? ORDER BY id DESC LIMIT 1",
                    (src_path,),
                )
                hist = cur.fetchone()
                if not hist:
                    conn.close()
                    return False, f"整理历史未找到成功记录: {os.path.basename(src_path)}"
                if int(hist[0] or 0) != 1:
                    conn.close()
                    return False, f"最近一次整理失败 (status={hist[0]}): {os.path.basename(src_path)}"

            conn.close()
            return True, "ok"
        except Exception as err:
            return False, f"核查 MP 数据库异常: {err}"

    def _retry_failed_transfers(self, now_ts: float, now_str: str) -> int:
        """
        检查 MoviePilot V3 整理队列中因 115 风控/网络异常转入人工复核（manual_review）
        或执行失败（failed）的任务，按冷却间隔自动放行重试，单次最多触发 3 条防风控。
        """
        if not self._auto_retry_transfer:
            return 0

        try:
            from app.chain.transfer import TransferChain
            from app.application.transfer.execution import (
                TransferExecutionCommand,
                TransferExecutionState,
                TransferManualReviewDecision,
                TransferManualReviewQuery,
            )
        except Exception as err:
            logger.debug(f"{self.LOG_TAG}当前环境不支持 MP V3 durable 整理重试接口: {err}")
            return 0

        try:
            tc = TransferChain()
            repo = getattr(tc, "transfer_execution_repository", None)
            if repo is None:
                return 0
        except Exception as err:
            logger.debug(f"{self.LOG_TAG}获取 TransferChain 实例失败，跳过本次整理重试检查: {err}")
            return 0

        retry_hist: Dict[str, Dict[str, Any]] = self.get_data("transfer_retry_history") or {}
        hist_changed = False
        interval_sec = max(300, self._transfer_retry_interval_minutes * 60)
        max_per_run = 3
        retried_count = 0
        active_task_ids: Set[str] = set()

        # 1. 检查 manual_review（如 115 风控导致外部状态 unknown 被拦截的任务）
        try:
            review_page = TransferManualReviewQuery(repo).list(
                state=TransferExecutionState.MANUAL_REVIEW,
                page=1,
                page_size=50,
            )
            review_items = list(getattr(review_page, "items", None) or [])
        except Exception as err:
            logger.warning(f"{self.LOG_TAG}查询 MP 人工复核整理队列失败: {err}")
            review_items = []

        for item in review_items:
            task_id = str(getattr(item, "task_id", "") or "")
            if not task_id:
                continue
            active_task_ids.add(task_id)

            src_obj = getattr(item, "source", None)
            src_storage = str(getattr(src_obj, "storage", "local") or "local")
            src_path = str(getattr(src_obj, "path", "") or "")
            step_obj = getattr(item, "step", None)
            op_id = str(getattr(step_obj, "operation_id", "") or "")
            step_err = str(getattr(step_obj, "error", "") or "")

            if not op_id or not self._is_retryable_transfer_error(step_err):
                continue
            if src_storage == "local" and src_path and not os.path.exists(src_path):
                continue

            rec = retry_hist.get(task_id) or {"count": 0, "last_try": 0.0, "notified_exhausted": False, "path": src_path}
            if int(rec.get("count") or 0) >= self._transfer_retry_max_count:
                if not rec.get("notified_exhausted"):
                    rec["notified_exhausted"] = True
                    rec["updated_at"] = now_str
                    retry_hist[task_id] = rec
                    hist_changed = True
                    self._send_notice(
                        "qB逐集接力：整理自动重试已达上限",
                        f"文件 {os.path.basename(src_path) or task_id} 已自动重试 {self._transfer_retry_max_count} 次仍失败，请检查 115 状态或到整理队列人工处理。\n最近报错：{step_err[:200]}",
                    )
                continue

            if now_ts - float(rec.get("last_try") or 0.0) < interval_sec:
                continue
            if retried_count >= max_per_run:
                continue

            try:
                TransferExecutionCommand(repo).resolve_manual_review(
                    task_id=task_id,
                    operation_id=op_id,
                    decision=TransferManualReviewDecision.NOT_APPLIED,
                    actor="QbRelay",
                    reason=f"QbRelay 定时自动重试（第 {int(rec.get('count') or 0) + 1} 次），疑似 115 风控或临时异常",
                )
                rec["count"] = int(rec.get("count") or 0) + 1
                rec["last_try"] = now_ts
                rec["path"] = src_path
                rec["updated_at"] = now_str
                retry_hist[task_id] = rec
                hist_changed = True
                retried_count += 1
                logger.info(
                    f"{self.LOG_TAG}已自动放行人工复核整理任务重整（第 {rec['count']}/{self._transfer_retry_max_count} 次）: "
                    f"{os.path.basename(src_path) or task_id}（原报错: {step_err[:120]}）"
                )
            except Exception as err:
                logger.warning(f"{self.LOG_TAG}自动放行人工复核任务失败 ({task_id}): {err}")

        # 2. 检查 transferpending 中 execution_state = 'failed' 的临时异常任务
        db_path = Path(settings.CONFIG_PATH) / "user.db"
        if db_path.exists():
            try:
                conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
                cur = conn.cursor()
                cur.execute(
                    "SELECT task_id, storage, src_path, last_error "
                    "FROM transferpending WHERE execution_state = 'failed' ORDER BY id DESC LIMIT 30"
                )
                failed_rows = cur.fetchall()
                conn.close()
            except Exception as err:
                logger.debug(f"{self.LOG_TAG}读取 transferpending failed 记录跳过: {err}")
                failed_rows = []

            for row in failed_rows:
                task_id = str(row[0] or "")
                src_storage = str(row[1] or "local")
                src_path = str(row[2] or "")
                last_err = str(row[3] or "")
                if not task_id:
                    continue
                active_task_ids.add(task_id)

                if not self._is_retryable_transfer_error(last_err):
                    continue
                if src_storage == "local" and src_path and not os.path.exists(src_path):
                    continue

                rec = retry_hist.get(task_id) or {"count": 0, "last_try": 0.0, "notified_exhausted": False, "path": src_path}
                if int(rec.get("count") or 0) >= self._transfer_retry_max_count:
                    if not rec.get("notified_exhausted"):
                        rec["notified_exhausted"] = True
                        rec["updated_at"] = now_str
                        retry_hist[task_id] = rec
                        hist_changed = True
                        self._send_notice(
                            "qB逐集接力：整理自动重试已达上限",
                            f"文件 {os.path.basename(src_path) or task_id} 已自动重试 {self._transfer_retry_max_count} 次仍失败，请检查 115 状态。\n最近报错：{last_err[:200]}",
                        )
                    continue

                if now_ts - float(rec.get("last_try") or 0.0) < interval_sec:
                    continue
                if retried_count >= max_per_run:
                    continue

                try:
                    # 绕过 MP V3 内核缺陷：resolve_overwrite 遇到 115 超时时会被标为 succeeded 并缓存旧 failure，
                    # 导致直接 request_retry 仍瞬间吐旧错；重试前先清理该条带 failure 的脏 resolve_overwrite 步骤。
                    if db_path.exists():
                        try:
                            wconn = sqlite3.connect(str(db_path), timeout=5)
                            wcur = wconn.cursor()
                            wcur.execute(
                                "DELETE FROM transferexecutionstep "
                                "WHERE task_id = ? AND kind = 'resolve_overwrite' "
                                "AND state = 'succeeded' AND result_payload LIKE '%\"failure\": {%'",
                                (task_id,),
                            )
                            if wcur.rowcount > 0:
                                logger.info(
                                    f"{self.LOG_TAG}已清理任务 {task_id[:8]} 缓存旧 115 报错的脏 resolve_overwrite 步骤 ({wcur.rowcount} 条)"
                                )
                            wconn.commit()
                            wconn.close()
                        except Exception as step_err:
                            logger.debug(f"{self.LOG_TAG}清理脏 resolve_overwrite 步骤跳过: {step_err}")

                    res = TransferExecutionCommand(repo).request_retry(
                        task_id=task_id,
                        reason=f"QbRelay 定时自动重试失败整理（第 {int(rec.get('count') or 0) + 1} 次）",
                        requested_by="QbRelay",
                    )
                    if getattr(res, "accepted", False):
                        rec["count"] = int(rec.get("count") or 0) + 1
                        rec["last_try"] = now_ts
                        rec["path"] = src_path
                        rec["updated_at"] = now_str
                        retry_hist[task_id] = rec
                        hist_changed = True
                        retried_count += 1
                        logger.info(
                            f"{self.LOG_TAG}已自动提交失败整理任务重试（第 {rec['count']}/{self._transfer_retry_max_count} 次）: "
                            f"{os.path.basename(src_path) or task_id}（原报错: {last_err[:120]}）"
                        )
                except Exception as err:
                    logger.warning(f"{self.LOG_TAG}自动重试失败整理任务异常 ({task_id}): {err}")

        # 3. 唤醒 MP durable 整理恢复线程立即消费 retry_wait
        if retried_count > 0:
            wakeup = getattr(tc, "_recovery_wakeup_event", None)
            if wakeup is not None:
                try:
                    wakeup.set()
                except Exception:
                    pass

        # 清理已解决/不再存在的旧重试记录
        stale_keys = [
            tid for tid, rec in retry_hist.items()
            if tid not in active_task_ids and (now_ts - float(rec.get("last_try") or 0.0)) > 86400
        ]
        for tid in stale_keys:
            retry_hist.pop(tid, None)
            hist_changed = True

        if hist_changed:
            self.save_data("transfer_retry_history", retry_hist)

        return retried_count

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

    # ---- 核心巡检逻辑 ----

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

        # 0. 检查并定时自动重试 MP 整理失败 / 人工复核（115 风控）任务（低水位也允许执行，以便上传后释放空间）
        try:
            self._retry_failed_transfers(now_ts, now_str)
        except Exception as err:
            logger.warning(f"{self.LOG_TAG}执行失败整理自动重试异常: {err}")

        # 1. 磁盘水位检查（低水位仅暂停下载，不提前 return，允许继续清理已整理文件自愈）
        free_gb = self._get_free_disk_gb()
        disk_state: Dict[str, Any] = self.get_data("disk_guard_state") or {}
        paused_by_disk: Dict[str, List[str]] = dict(disk_state.get("paused_hashes") or {})
        disk_state_changed = False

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
                        # 记录被磁盘保护暂停的任务（用于空间恢复后自动恢复非接力小包）
                        prev = set(paused_by_disk.get(svc_name) or [])
                        prev.update(dl_hashes)
                        paused_by_disk[svc_name] = list(prev)
                        disk_state_changed = True
                        logger.info(f"{self.LOG_TAG}[{svc_name}] 已暂停 {len(dl_hashes)} 个下载中任务")
                if not self._disk_paused:
                    self._disk_paused = True
                    disk_state_changed = True
                if not self._disk_alert_sent:
                    self._disk_alert_sent = True
                    disk_state_changed = True
                    self._send_notice(
                        "qB逐集接力：磁盘空间不足已暂停",
                        f"检测路径 {self._disk_check_path} 剩余 {free_gb} GB（低于 {self._min_free_gb} GB），"
                        f"已自动暂停下载任务（仍继续清理已整理文件以释放空间），待恢复至 {self._min_free_gb + self._resume_buffer_gb:.1f} GB 后自动恢复。",
                    )
            elif (self._disk_paused or paused_by_disk) and free_gb >= (self._min_free_gb + self._resume_buffer_gb):
                logger.info(f"{self.LOG_TAG}磁盘剩余空间已恢复至 {free_gb}GB，解除水位暂停状态")
                # 自动恢复此前因磁盘保护被暂停的非接力任务（大季包交由第二阶段按并发上限调度）
                if self._auto_resume and paused_by_disk:
                    for svc_name, svc in services.items():
                        saved_hashes = set(paused_by_disk.get(svc_name) or [])
                        if not saved_hashes:
                            continue
                        qb = svc.instance
                        torrents, err = qb.get_torrents()
                        if err or not torrents:
                            continue
                        resume_non_relay = [
                            t.hash for t in torrents
                            if t.hash in saved_hashes
                            and getattr(t, "state", "") in PAUSED_DL_STATES
                            and RELAY_TAG not in _parse_tags(getattr(t, "tags", ""))
                            and DONE_TAG not in _parse_tags(getattr(t, "tags", ""))
                        ]
                        if resume_non_relay:
                            qb.start_torrents(ids=resume_non_relay)
                            logger.info(
                                f"{self.LOG_TAG}[{svc_name}] 磁盘恢复安全水位，已自动恢复 {len(resume_non_relay)} 个被暂停的非接力任务"
                            )
                paused_by_disk = {}
                self._disk_paused = False
                self._disk_alert_sent = False
                disk_state_changed = True

        if disk_state_changed:
            self.save_data(
                "disk_guard_state",
                {
                    "paused": self._disk_paused,
                    "alert_sent": self._disk_alert_sent,
                    "paused_hashes": paused_by_disk,
                    "updated_at": now_str,
                },
            )

        # 2. 读取持久化状态
        relay_tasks: Dict[str, Dict[str, Any]] = self.get_data("relay_tasks") or {}
        state_changed = False
        existing_hashes: Set[str] = set()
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
                tsize = int(getattr(t, "size", 0) or 0)
                tprogress = float(getattr(t, "progress", 0) or 0)
                tdlspeed_kbps = round(float(getattr(t, "dlspeed", 0) or 0) / 1024.0, 1)
                tsave_path = str(getattr(t, "save_path", "") or "")
                tags = _parse_tags(getattr(t, "tags", ""))

                if DONE_TAG in tags:
                    continue

                if self._only_mp_tag and self._mp_tag and self._mp_tag not in tags:
                    continue

                if thash not in relay_tasks:
                    threshold_bytes = int(self._size_threshold_gb * (1024 ** 3))

                    if (
                        self._clean_small_torrents
                        and RELAY_TAG not in tags
                        and self._transferred_tag in tags
                        and tprogress >= 0.999
                    ):
                        files = qb.get_files(tid=thash) or []
                        ordered_vids, _, _ = self._extract_video_and_sub_map(files)
                        if tsize < threshold_bytes or len(ordered_vids) < 2:
                            ok_del, reason = self._verify_files_transferred_ok(tsave_path, files, ordered_vids)
                            if not ok_del:
                                warn_key = f"small:{thash}"
                                if warn_key not in self._unverified_warned:
                                    self._unverified_warned.add(warn_key)
                                    logger.warning(
                                        f"{self.LOG_TAG}[{svc_name}] 防误删拦截！小包《{tname}》虽带有「{self._transferred_tag}」标签，但未确认成功入库（{reason}），保留种子及文件等待重试"
                                    )
                                continue
                            self._unverified_warned.discard(f"small:{thash}")
                            logger.info(
                                f"{self.LOG_TAG}[{svc_name}] 小包/单文件《{tname}》已核验确认入库成功，自动删除种子及本地文件"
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
                        "total_low_speed_sec": 0.0,
                        "last_low_check_ts": None,
                        "demoted_at": 0.0,
                        "last_speed_kbps": tdlspeed_kbps,
                        "updated_at": now_str,
                    }
                    state_changed = True
                    pending_schedule.append((svc_name, qb, t, thash))
                    continue

                task = relay_tasks[thash]
                if task.get("status") == "completed":
                    continue

                task["last_speed_kbps"] = tdlspeed_kbps
                ordered_vids = list(task.get("ordered_video_ids") or [])
                active_ids = list(task.get("active_ids") or [])
                completed_ids = list(task.get("completed_ids") or [])

                if self._transferred_tag and self._transferred_tag in tags:
                    files = qb.get_files(tid=thash)
                    if not files:
                        continue
                    ok_del, reason = self._verify_files_transferred_ok(tsave_path, files, active_ids)
                    if not ok_del:
                        warn_key = f"relay:{thash}:{active_ids}"
                        if warn_key not in self._unverified_warned:
                            self._unverified_warned.add(warn_key)
                            logger.warning(
                                f"{self.LOG_TAG}[{svc_name}] 防误删拦截！大季包《{tname}》当前批次 {active_ids} 虽带有「{self._transferred_tag}」标签，但未确认成功入库（{reason}），暂不删本地文件、暂不推进下一集"
                            )
                        continue
                    self._unverified_warned.discard(f"relay:{thash}:{active_ids}")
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
                            "total_low_speed_sec": 0.0,
                            "last_low_check_ts": None,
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
                            "total_low_speed_sec": 0.0,
                            "last_low_check_ts": None,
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

        # ---- 第二阶段：低速轮换 + 死种自动换源 + 并发队列调度 ----
        if not self._disk_paused and pending_schedule:
            replaced_hashes: Set[str] = set()
            has_waiting_candidates = len(pending_schedule) > self._max_active_relays

            if self._stall_speed_kb > 0:
                stall_sec = self._stall_timeout_minutes * 60
                dead_sec = self._dead_timeout_minutes * 60

                for svc_name, qb, t, thash in list(pending_schedule):
                    task = relay_tasks[thash]
                    tstate = str(getattr(t, "state", ""))
                    tprogress = float(getattr(t, "progress", 0) or 0)
                    tsize = int(getattr(t, "size", 0) or 0)
                    tname = str(getattr(t, "name", thash))
                    speed_kbps = float(task.get("last_speed_kbps") or 0.0)

                    if task.get("status") == "downloading" and tstate in DOWNLOADING_STATES and tprogress < 0.999:
                        if speed_kbps < self._stall_speed_kb:
                            since = task.get("low_speed_since")
                            last_chk = task.get("last_low_check_ts")
                            if not since:
                                task["low_speed_since"] = now_ts
                                task["last_low_check_ts"] = now_ts
                                state_changed = True
                            else:
                                delta = max(0.0, min(600.0, now_ts - float(last_chk or since)))
                                task["total_low_speed_sec"] = float(task.get("total_low_speed_sec") or 0.0) + delta
                                task["last_low_check_ts"] = now_ts
                                state_changed = True

                                # 优先检查是否达到「死种自动换源」阈值
                                if (
                                    self._dead_replace_enabled
                                    and task["total_low_speed_sec"] >= dead_sec
                                ):
                                    if self._try_replace_dead_torrent(svc_name, qb, thash, tname, tsize):
                                        replaced_hashes.add(thash)
                                        relay_tasks.pop(thash, None)
                                        state_changed = True
                                        continue

                                # 其次检查「低速让位轮换」
                                if has_waiting_candidates and (now_ts - float(since)) >= stall_sec:
                                    logger.warning(
                                        f"{self.LOG_TAG}[{svc_name}] 《{tname}》持续低速"
                                        f"（当前 {_format_speed(speed_kbps)} < {self._stall_speed_kb:.0f} KB/s，"
                                        f"本次持续 {self._stall_timeout_minutes} 分钟，累计 {task['total_low_speed_sec'] / 60:.0f} 分钟），"
                                        f"暂缓让位并切换队列中其他种子"
                                    )
                                    qb.stop_torrents(ids=thash)
                                    task["status"] = "demoted"
                                    task["demoted_at"] = now_ts
                                    task["low_speed_since"] = None
                                    task["last_low_check_ts"] = None
                                    task["updated_at"] = now_str
                                    state_changed = True
                        else:
                            # 速度恢复正常，清零低速计数
                            if task.get("low_speed_since") is not None or float(task.get("total_low_speed_sec") or 0.0) > 0:
                                task["low_speed_since"] = None
                                task["total_low_speed_sec"] = 0.0
                                task["last_low_check_ts"] = None
                                state_changed = True

            if replaced_hashes:
                pending_schedule = [x for x in pending_schedule if x[3] not in replaced_hashes]

            # 按优先级排序：未让位优先 > 最早让位 > 已在下载 > 添加时间
            def _sched_sort_key(item: Tuple[str, Any, Any, str]) -> Tuple[int, float, int, int]:
                _, _, tor, h = item
                tk = relay_tasks[h]
                demoted_at = float(tk.get("demoted_at") or 0.0)
                is_demoted = 1 if demoted_at > 0 else 0
                is_running = 0 if tk.get("status") == "downloading" else 1
                added = int(getattr(tor, "added_on", 0) or 0)
                return (is_demoted, demoted_at, is_running, added)

            pending_schedule.sort(key=_sched_sort_key)

            for idx, (svc_name, qb, t, thash) in enumerate(pending_schedule):
                task = relay_tasks[thash]
                tstate = str(getattr(t, "state", ""))
                tname = str(getattr(t, "name", thash))

                if idx < self._max_active_relays:
                    # 防优先级漂移：确保未达 95% 进度的非当前批次文件不会被意外勾选
                    try:
                        cur_files = qb.get_files(tid=thash) or []
                        if cur_files:
                            _, v2s, _ = self._extract_video_and_sub_map(cur_files)
                            allowed_ids = set(task.get("active_ids") or [])
                            for vid in list(allowed_ids):
                                allowed_ids.update(v2s.get(vid, []))
                            drift_ids = []
                            for f_idx, f_obj in enumerate(cur_files):
                                fid = int(getattr(f_obj, "index", f_obj.get("index", f_idx) if isinstance(f_obj, dict) else f_idx))
                                prio = int(getattr(f_obj, "priority", f_obj.get("priority", 0) if isinstance(f_obj, dict) else 0))
                                fprog = float(getattr(f_obj, "progress", f_obj.get("progress", 0) if isinstance(f_obj, dict) else 0))
                                if prio > 0 and fid not in allowed_ids and fprog < 0.95:
                                    drift_ids.append(fid)
                            if drift_ids:
                                qb.set_files(torrent_hash=thash, file_ids=drift_ids, priority=0)
                                logger.warning(f"{self.LOG_TAG}[{svc_name}] 检测到《{tname}》优先级漂移，已将多余文件 {drift_ids} 重置为不下载")
                    except Exception as err:
                        logger.debug(f"{self.LOG_TAG}防优先级漂移检查跳过 ({tname}): {err}")

                    if self._auto_resume and tstate in PAUSED_DL_STATES:
                        qb.start_torrents(ids=thash)
                        logger.info(f"{self.LOG_TAG}[{svc_name}] 启动/轮换接力种子《{tname}》开始下载")
                    if task.get("status") != "downloading":
                        task["status"] = "downloading"
                        task["low_speed_since"] = None
                        task["last_low_check_ts"] = None
                        task["updated_at"] = now_str
                        state_changed = True
                else:
                    if tstate in DOWNLOADING_STATES:
                        qb.stop_torrents(ids=thash)
                        logger.info(f"{self.LOG_TAG}[{svc_name}] 并发已满，暂停《{tname}》进入排队")
                    if task.get("status") not in ("queued", "demoted"):
                        task["status"] = "queued"
                        task["low_speed_since"] = None
                        task["last_low_check_ts"] = None
                        task["updated_at"] = now_str
                        state_changed = True

        # 清理已从 qB 删除的旧任务记录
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
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "delete_transferred_files",
                                            "label": "单集整理后删本地（copy必开）",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "clean_small_torrents",
                                            "label": "小包整理后自动删种及文件",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "dead_replace_enabled",
                                            "label": "死种自动换源重下",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "auto_resume",
                                            "label": "空间充足自动恢复暂停种子",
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
                                        "props": {"model": "stall_speed_kb", "label": "低速阈值 (KB/s, 0禁用)", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "stall_timeout_minutes", "label": "低速让位超时 (分钟)", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "dead_timeout_minutes", "label": "死种换源累计超时 (分钟)", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "dead_max_retries", "label": "单剧最多自动换源次数", "type": "number"},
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
                                        "component": "VTextField",
                                        "props": {"model": "min_free_gb", "label": "磁盘最低保留空间 (GB, 0禁用)", "type": "number"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {"model": "path_mapping", "label": "qB→容器路径映射（如 /home/iota:/iota）"},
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
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "auto_retry_transfer",
                                            "label": "定时自动重试整理失败/人工复核任务",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "transfer_retry_interval_minutes",
                                            "label": "失败整理重试冷却间隔 (分钟)",
                                            "type": "number",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "transfer_retry_max_count",
                                            "label": "单任务最大自动重试整理次数",
                                            "type": "number",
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
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "低速让位（默认10分钟）会先暂缓并切换其他种子；若累计低速超过死种换源超时（默认60分钟），插件会自动搜索同剧同季且做种数≥1的新源。开启「失败整理自动重试」后，遇到 115 风控/网络异常转入人工复核或失败的整理任务会按冷却间隔自动放行重试。",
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
            "dead_replace_enabled": True,
            "dead_timeout_minutes": 60,
            "dead_max_retries": 2,
            "auto_retry_transfer": True,
            "transfer_retry_interval_minutes": 30,
            "transfer_retry_max_count": 6,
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
            low_min = int(float(item.get("total_low_speed_sec") or 0) // 60)
            st_label = status_map.get(st, st)
            if low_min > 0 and st != "completed":
                st_label = f"{st_label} (低速累计 {low_min}m)"
            rows.append({
                "component": "tr",
                "content": [
                    {"component": "td", "text": item.get("name", "")},
                    {"component": "td", "text": f"{done_cnt} / {total_cnt} 集"},
                    {"component": "td", "text": speed_str},
                    {"component": "td", "text": st_label},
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
                                    "text": (
                                        f"磁盘状态：{disk_status} ｜ 剩余可用：{disk_text}（阈值 {self._min_free_gb} GB）"
                                        f" ｜ 低速让位：<{self._stall_speed_kb:.0f} KB/s 持续 {self._stall_timeout_minutes}m"
                                        f" ｜ 死种换源：{'开启' if self._dead_replace_enabled else '关闭'}（累计 {self._dead_timeout_minutes}m）"
                                        f" ｜ 整理重试：{'开启' if self._auto_retry_transfer else '关闭'}（每 {self._transfer_retry_interval_minutes}m，上限 {self._transfer_retry_max_count} 次）"
                                    ),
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
