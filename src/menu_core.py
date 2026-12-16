"""
Uber Eats 菜單核心擷取與資料轉換引擎 (Menu Scraper & Schema.org Converter Core)

【核心功能】
1. 官方原生 RPC JSON API (getStoreV1) 高速菜單擷取：
   - 直接採用 Uber Eats Web 前端原生 RPC API 取得完整 JSON 資料。
   - 抓取速度極快，單店 ~0.15 秒完成。
2. Schema.org Restaurant 雙向相容引擎 (convert_api_data_to_schema)：
   - 將原生 RPC JSON 轉換為標準 Schema.org JSON-LD 規範。
   - 包含營業時間 (OpeningHoursSpecification)、評分、地址、菜單商品等完整屬性。
3. 自適應調步與看門狗即時監控 (AdaptiveRateLimiter & crawl_stores_with_watchdog)：
   - 執行緒安全速率控制、HTTP 429 全域避讓與多線程並發採集。
"""

import os
import sys
import time
import json
import re
import csv
import html
import random
import hashlib
import base64
import uuid
import threading
import urllib.parse
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections import deque
import requests
from snapshot_validation import validate_document
from verified_prices import quote_from_native_item, reconcile_duplicate_skus
from catalog_web_fields import web_catalog_fields

TW_TZ = timezone(timedelta(hours=8))

def attach_delivery_location(session, store_item: dict) -> bool:
    """Use the same actual delivery coordinate for getStoreV1 as getFeedV1.

    Without the location cookie, Uber can return an out-of-area/closed
    store status despite returning a menu. A valid OPEN signal is still
    required separately by price_observation_valid.
    """
    points = store_item.get("discovered_points") or []
    if not points or not isinstance(points[0], dict):
        return False
    point = points[0]
    try:
        latitude = float(point["lat"])
        longitude = float(point["lon"])
    except (KeyError, ValueError, TypeError):
        return False
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        return False
    county = str(point.get("county") or "台北市")
    address_ref = f"{county}座標點#foodradar"
    location_cookie = {
        "address": {
            "address1": address_ref, "address2": "", "aptOrSuite": "",
            "city": county, "country": "TW", "postalCode": "100",
            "region": ""
        },
        "latitude": latitude, "longitude": longitude,
        "reference": address_ref, "referenceType": "google_places",
        "type": "google_places"
    }
    session.cookies.set(
        "uev2.loc",
        urllib.parse.quote(json.dumps(location_cookie, ensure_ascii=False)),
        domain=".ubereats.com"
    )
    return True



# 確保標準輸出支援 UTF-8
if hasattr(sys.stdout, 'reconfigure'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
        sys.stderr.reconfigure(encoding='utf-8')
    except Exception:
        pass


def normalize_store_uuid(raw_uuid: str, store_url: str = "") -> str:
    """將 22/24 碼 base64 slug、32 碼 hex 或 36 碼 UUID 標準化為 36 碼小寫標準 UUID"""
    candidates = [raw_uuid]
    if store_url:
        m = re.search(r'/store/[^/?#]+/([a-zA-Z0-9_-]+)', store_url)
        if m:
            candidates.append(m.group(1))
    for val in candidates:
        if not val or not isinstance(val, str):
            continue
        val = val.strip()
        if len(val) == 36 and val.count('-') == 4:
            return val.lower()
        if len(val) in (22, 24):
            try:
                padded = val.replace('-', '+').replace('_', '/') + '=='
                raw_bytes = base64.b64decode(padded)
                if len(raw_bytes) == 16:
                    return str(uuid.UUID(bytes=raw_bytes)).lower()
            except Exception:
                pass
        if len(val) == 32:
            try:
                return str(uuid.UUID(hex=val)).lower()
            except Exception:
                pass
    return raw_uuid or ''


def canonical_store_uuid(raw_uuid: str, store_url: str = "") -> str:
    """Canonical Uber store key: prefer the UUID encoded in its actual URL.

    Feed cards occasionally inherit a parent storeUuid. The encoded UUID in
    /store/<slug>/<base64-id> identifies the clicked storefront consistently
    across crawls. Fall back to the supplied UUID when no valid URL ID exists.
    """
    url_id = normalize_store_uuid("", store_url)
    try:
        return str(uuid.UUID(url_id))
    except (ValueError, TypeError, AttributeError):
        return normalize_store_uuid(raw_uuid, store_url)


def get_md5_hash(text: str) -> str:
    """產生字串的 MD5 Hash 為唯一 ID"""
    return hashlib.md5(text.encode('utf-8')).hexdigest()


def clean_filename(name: str) -> str:
    """清理檔名中的特殊字元"""
    cleaned = re.sub(r'[\\/*?:"<>| ]', '_', name)
    return cleaned[:60].strip('_')


def parse_review_count(raw_str) -> int:
    """解析評論字串 (如 '35000+', '1,200') 為整數"""
    if raw_str is None:
        return None
    s = str(raw_str).replace('+', '').replace(',', '').strip()
    try:
        return int(s)
    except ValueError:
        return None


def response_retry_after(response):
    """Honor a server's Retry-After seconds or HTTP-date, if present."""
    value = getattr(response, "headers", {}).get("Retry-After")
    if value is None:
        return None
    try:
        return max(0.0, float(int(value)))
    except (ValueError, TypeError, OverflowError):
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is None:
                date = date.replace(tzinfo=timezone.utc)
            return max(0.0, (date - datetime.now(timezone.utc)).total_seconds())
        except (ValueError, TypeError, OverflowError):
            return None


class AdaptiveRateLimiter:
    """Global adaptive Uber API pace: fast when healthy, cautious after 429.

    All callers (store and catalog) share this limiter. Unlike the former
    fixed 0.8-1.1-second delay, healthy traffic starts at the measured
    pre-incident pace; native 429 responses enforce a shared cooldown and
    temporarily slow *all* workers. Sustained successes gradually restore
    the baseline. No response is dropped or synthesized.
    """

    def __init__(self, min_interval: float = 0.18, max_interval: float = 0.30):
        if not 0 < min_interval <= max_interval:
            raise ValueError("Invalid API request intervals")
        self.min_interval = min_interval
        self.max_interval = max_interval
        self.lock = threading.Lock()
        self.condition = threading.Condition(self.lock)
        self.pending = deque()
        self.wait_seconds = 0.0
        self.max_wait_seconds = 0.0
        self.peak_waiters = 0
        self.last_request_time = 0.0
        self.pause_until = 0.0
        self.current_interval = min_interval
        self.last_throttle_at = 0.0
        self.success_streak = 0
        self.total_requests = 0
        self.successful_requests = 0
        self.throttle_events = 0
        self.access_403_events = 0
        self.access_401_events = 0
        self.cooldown_scheduled_seconds = 0.0
        self.stop_on_access_rejection = False
        self._access_stopped = threading.Event()

    def access_stopped(self):
        return self._access_stopped.is_set()

    def reject_access(self, code=None):
        with self.condition:
            if str(code) == "403": self.access_403_events += 1
            if str(code) == "401": self.access_401_events += 1
            if self.stop_on_access_rejection:
                self._access_stopped.set()
                self.condition.notify_all()

    def wait(self):
        """FIFO admission: only the queue head may acquire the next API slot."""
        started = time.monotonic()
        ticket = object()
        jitter = random.uniform(0, self.max_interval - self.min_interval)
        with self.condition:
            self.pending.append(ticket)
            self.peak_waiters = max(self.peak_waiters, len(self.pending))
            try:
                while True:
                    if self.access_stopped():raise RuntimeError('worker access stopped')
                    if self.pending[0] is not ticket:
                        self.condition.wait()
                        continue
                    now = time.monotonic()
                    earliest = max(self.pause_until,
                                   self.last_request_time + self.current_interval + jitter)
                    if earliest <= now:
                        self.last_request_time = now
                        self.total_requests += 1
                        elapsed = now - started
                        self.wait_seconds += elapsed
                        self.max_wait_seconds = max(self.max_wait_seconds, elapsed)
                        self.pending.popleft()
                        self.condition.notify_all()
                        return
                    # Recheck after waking: concurrent 429 may extend cooldown.
                    self.condition.wait(timeout=earliest - now)
            finally:
                if ticket in self.pending:
                    self.pending.remove(ticket)
                    self.condition.notify_all()

    def record_success(self):
        """Restore former fast pace only after stable successful responses."""
        with self.lock:
            self.successful_requests += 1
            self.success_streak += 1
            if (self.current_interval > self.min_interval
                    and self.success_streak >= 40
                    and time.monotonic() - self.last_throttle_at >= 60):
                self.current_interval = max(
                    self.min_interval, round(self.current_interval * 0.80, 3))
                self.success_streak = 0
                self.condition.notify_all()
                print("API_RATE_RECOVERY=" + json.dumps(
                    {"interval_seconds": self.current_interval}), flush=True)

    def trigger_backoff(self, backoff_seconds: float, reason: str = "HTTP 429", retry_after=None):
        """Global cooldown on HTTP 429 *or* HTTP-200 application code 429.

        Increase pace interval only when the API confirms throttling, rather
        than penalizing all normal requests permanently.
        """
        with self.lock:
            now = time.monotonic()
            self.throttle_events += 1
            self.last_throttle_at = now
            self.success_streak = 0
            self.current_interval = min(
                2.0, max(0.65, round(self.current_interval * 1.6, 3)))
            seconds = max(0.0, min(float(backoff_seconds), 120.0))
            if retry_after is not None:
                seconds = max(seconds, float(retry_after))
            new_until = max(self.pause_until, now + seconds)
            self.cooldown_scheduled_seconds += max(0.0, new_until - max(now, self.pause_until))
            self.pause_until = new_until
            self.condition.notify_all()
            print(
                "API_RATE_LIMIT=" + json.dumps({
                    "reason": reason,
                    "cooldown_seconds": seconds,
                    "interval_seconds": self.current_interval,
                    "throttle_events": self.throttle_events,
                }, ensure_ascii=False), flush=True)

    def cooldown_remaining(self):
        with self.lock:
            return max(0.0,self.pause_until-time.monotonic())

    def snapshot(self):
        with self.lock:
            return {
                "requests": self.total_requests,
                "successes": self.successful_requests,
                "rate_limit_events": self.throttle_events,
                "access_403_events": self.access_403_events,
                "access_401_events": self.access_401_events,
                "access_stopped": self.access_stopped(),
                "cooldown_elapsed_seconds": round(max(0.0, self.cooldown_scheduled_seconds - max(0.0, self.pause_until - time.monotonic())), 3),
                "interval_seconds": self.current_interval,
                "limiter_wait_seconds": round(self.wait_seconds, 3),
                "limiter_max_wait_seconds": round(self.max_wait_seconds, 3),
                "limiter_peak_waiters": self.peak_waiters,
                "cooldown_remaining_seconds": round(
                    max(0.0, self.pause_until - time.monotonic()), 1),
            }


# Restore the pre-100ms production interval; keep FIFO and shared 429 cooldown.
global_limiter = AdaptiveRateLimiter(min_interval=0.18, max_interval=0.30)

ALL_DAYS_OF_WEEK = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def minutes_to_time_str(mins: int) -> str:
    """將自午夜起算之分鐘數轉換為 HH:MM:SS 格式"""
    if mins is None:
        return "00:00:00"
    if mins >= 1440:
        mins = 1439
    h = mins // 60
    m = mins % 60
    return f"{h:02d}:{m:02d}:00"


def parse_day_range_to_days(day_range_str: str) -> list:
    """將 'Monday - Thursday', 'Sunday', 'Daily' 等字串展開為星期清單"""
    if not day_range_str:
        return ALL_DAYS_OF_WEEK
    s = day_range_str.strip()
    if s.lower() in ["daily", "everyday", "every day", "整週", "每天"]:
        return ALL_DAYS_OF_WEEK
    if " - " in s or "-" in s:
        parts = [p.strip() for p in s.split("-")]
        if len(parts) == 2:
            start_day, end_day = parts[0], parts[1]
            try:
                start_idx = ALL_DAYS_OF_WEEK.index(start_day)
                end_idx = ALL_DAYS_OF_WEEK.index(end_day)
                if start_idx <= end_idx:
                    return ALL_DAYS_OF_WEEK[start_idx:end_idx + 1]
                else:
                    return ALL_DAYS_OF_WEEK[start_idx:] + ALL_DAYS_OF_WEEK[:end_idx + 1]
            except ValueError:
                pass
    for d in ALL_DAYS_OF_WEEK:
        if d.lower() == s.lower():
            return [d]
    return [s]


def parse_hours_to_opening_hours_specification(hours_list: list) -> list:
    """將 getStoreV1 原生 hours 分鐘制時段標準化解析為 Schema.org OpeningHoursSpecification"""
    specs = []
    if not isinstance(hours_list, list):
        return specs
    for item in hours_list:
        if not isinstance(item, dict):
            continue
        day_range = item.get("dayRange", "")
        days = parse_day_range_to_days(day_range)
        sections = item.get("sectionHours", [])
        if isinstance(sections, list):
            for sec in sections:
                if isinstance(sec, dict):
                    start_min = sec.get("startTime", 0)
                    end_min = sec.get("endTime", 1440)
                    specs.append({
                        "@type": "OpeningHoursSpecification",
                        "dayOfWeek": days,
                        "opens": minutes_to_time_str(start_min),
                        "closes": minutes_to_time_str(end_min)
                    })
    return specs


def convert_api_data_to_schema(api_data: dict, store_url: str, fallback_name: str = "") -> dict:
    """將 Uber Eats getStoreV1 API 原始 JSON 轉換為標準 Schema.org Restaurant JSON-LD 規格 (100% 完整保留欄位)"""
    title = api_data.get('title') or fallback_name or '未命名店家'
    loc = api_data.get('location') or {}
    rating_obj = api_data.get('rating') or {}
    
    rating_val = rating_obj.get('ratingValue')
    rev_cnt = parse_review_count(rating_obj.get('reviewCount'))
    cuisines = api_data.get('cuisineList') or []
    
    # 解析原生營業時間
    raw_hours = api_data.get('hours') or []
    opening_hours_specs = parse_hours_to_opening_hours_specification(raw_hours)
    
    # 解析原生營業狀態 (即時布林值)
    is_open_val = api_data.get('isOpen')
    is_open_bool = is_open_val is True if is_open_val is not None else None
    
    sections = []
    catalog = api_data.get('catalogSectionsMap') or {}
    for group_key, group_secs in catalog.items():
        if isinstance(group_secs, list):
            for sec in group_secs:
                if not isinstance(sec, dict):
                    continue
                sec_title_obj = sec.get('payload', {}).get('standardItemsPayload', {}).get('title', {})
                sec_title = sec_title_obj.get('text') if isinstance(sec_title_obj, dict) else sec.get('title', '')
                sec_title = str(sec_title or '').strip()
                
                catalog_items = sec.get('payload', {}).get('standardItemsPayload', {}).get('catalogItems', [])
                menu_items = []
                for it in catalog_items:
                    if not isinstance(it, dict):
                        continue
                    pname = str(it.get('title') or '').strip()
                    if not pname:
                        continue
                    
                    price_cents = it.get('price')
                    try:
                        price_num = round(float(price_cents) / 100.0, 2) if price_cents is not None else 0.0
                    except (ValueError, TypeError):
                        price_num = 0.0
                        
                    converted_item = {
                        "@type": "MenuItem",
                        "identifier": it.get("uuid") or it.get("itemUuid") or it.get("id"),
                        "name": pname,
                        "description": it.get('itemDescription') or '',
                        "offers": {
                            "@type": "Offer",
                            "price": f"{price_num:.2f}",
                            "priceCurrency": "TWD"
                        }
                    }
                    # V2: preserve numeric native price evidence, not a guessed
                    # promotion label inferred from categories or product names.
                    converted_item["verified_price"] = quote_from_native_item(it)
                    converted_item["catalog_web"] = web_catalog_fields(it)
                    # Product belongs to every native section where its UUID appears.
                    section_uuid = sec.get("catalogSectionUUID") or it.get("sectionUuid")
                    if isinstance(section_uuid, str) and section_uuid:
                        converted_item["catalog_web"]["section_uuid"] = section_uuid
                    menu_items.append(converted_item)
                    
                if menu_items or sec_title:
                    sections.append({
                        "@type": "MenuSection",
                        "name": sec_title or "一般商品",
                        "hasMenuItem": menu_items
                    })

    has_any_item = any(sec.get("hasMenuItem") for sec in sections)
    is_catalog_present = isinstance(api_data.get("catalogSectionsMap"), dict)
    
    if has_any_item:
        menu_status = "present"
    elif is_catalog_present:
        menu_status = "empty_confirmed"
    else:
        menu_status = "missing"

    schema_doc = {
        "@context": "http://schema.org",
        "@type": "Restaurant",
        "@id": store_url,
        "name": title,
        "isOpen": is_open_bool,
        "menu_status": menu_status,
        "telephone": api_data.get('phoneNumber') or "",
        "workingHoursTagline": api_data.get('workingHoursTagline') or "",
        "closedMessage": api_data.get('closedMessage') or "",
        "hasStorePromotion": bool(api_data.get('hasStorePromotion')),
        "address": {
            "@type": "PostalAddress",
            "streetAddress": loc.get('streetAddress') or loc.get('address'),
            "addressLocality": loc.get('city'),
            "addressRegion": loc.get('region'),
            "postalCode": loc.get('postalCode'),
            "addressCountry": loc.get('country') or "TW"
        },
        "geo": {
            "@type": "GeoCoordinates",
            "latitude": loc.get('latitude'),
            "longitude": loc.get('longitude')
        },
        "aggregateRating": {
            "@type": "AggregateRating",
            "ratingValue": rating_val,
            "reviewCount": rev_cnt
        },
        "servesCuisine": cuisines,
        "openingHoursSpecification": opening_hours_specs,
        "hasMenu": {
            "@type": "Menu",
            "hasMenuSection": sections
        },
        "potentialAction": {
            "@type": "OrderAction",
            "target": {
                "@type": "EntryPoint",
                "urlTemplate": store_url,
                "inLanguage": "zh-TW",
                "actionPlatform": [
                    "http://schema.org/DesktopWebPlatform",
                    "http://schema.org/MobileWebPlatform",
                    "http://schema.org/IOSPlatform",
                    "http://schema.org/AndroidPlatform"
                ]
            }
        }
    }
    return reconcile_duplicate_skus(schema_doc)


def create_inactive_store_schema(store_item: dict, store_url: str, store_uuid: str, store_id: str, time_prefix: str, reason: str = "inactive_account") -> dict:
    """為已下架/停業/失效之店家生成標準 Schema.org Restaurant JSON-LD 快照"""
    raw_name = store_item.get("name") or "未命名店家"
    name = html.unescape(str(raw_name)).strip() or "未命名店家"
    batch_id = time_prefix.rstrip("_")
    schema_doc = {
        "@context": "http://schema.org",
        "@type": "Restaurant",
        "@id": store_url,
        "name": name,
        "isOpen": False,
        "menu_status": "inactive_account",
        "telephone": "",
        "workingHoursTagline": "網頁已失效 / 停業",
        "closedMessage": "此店家已停業或網頁已失效",
        "hasStorePromotion": False,
        "address": {
            "@type": "PostalAddress",
            "streetAddress": "",
            "addressLocality": store_item.get("city") or "",
            "addressRegion": store_item.get("region") or "",
            "postalCode": "",
            "addressCountry": "TW"
        },
        "geo": {
            "@type": "GeoCoordinates",
            "latitude": store_item.get("store_lat") or store_item.get("latitude"),
            "longitude": store_item.get("store_lon") or store_item.get("longitude")
        },
        "aggregateRating": {
            "@type": "AggregateRating",
            "ratingValue": store_item.get("rating_score"),
            "reviewCount": store_item.get("rating_count")
        },
        "servesCuisine": [],
        "openingHoursSpecification": [],
        "hasMenu": {
            "@type": "Menu",
            "hasMenuSection": []
        },
        "potentialAction": {
            "@type": "OrderAction",
            "target": {
                "@type": "EntryPoint",
                "urlTemplate": store_url,
                "inLanguage": "zh-TW",
                "actionPlatform": [
                    "http://schema.org/DesktopWebPlatform",
                    "http://schema.org/MobileWebPlatform",
                    "http://schema.org/IOSPlatform",
                    "http://schema.org/AndroidPlatform"
                ]
            }
        },
        "store_id": store_id,
        "store_uuid": store_uuid,
        "batch_id": batch_id
    }
    return schema_doc


def fetch_single_store(store_item: dict, output_dir: str, time_prefix: str = "", max_retries: int = 3) -> dict:
    """
    採集單一店家資料並轉換為 Schema.org JSON 存檔
    【純原生 RPC getStoreV1 API 引擎】：
    1. 僅使用官方原生 RPC getStoreV1 API (高速、純 JSON、單位分自動換算為元)
    2. 若遇店家停權/下架 (410/404)，產出停業快照並回報「網頁已失效」
    3. 遇到暫時性錯誤、超時或 429 限流時，重試並退避，嚴禁使用 HTML 爬蟲
    """
    store_url = store_item["store_url"]
    store_uuid = normalize_store_uuid(store_item.get("store_uuid"), store_url)
    store_id = get_md5_hash(store_url)
    
    session = requests.Session()
    if not attach_delivery_location(session, store_item):
        # A missing delivery coordinate caused entire HF history batches to
        # contain "Delivery unavailable" despite complete menu payloads.
        # Never send getStoreV1 without the verified feed coordinate.
        session.close()
        return {
            "status": "FAILED",
            "store_name": store_item.get("name", "未命名店家"),
            "store_id": store_id,
            "store_url": store_url,
            "total_items": 0,
            "error": "Missing valid discovered_points delivery coordinate; refusing unlocated getStoreV1"
        }
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "*/*",
        "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
        "x-csrf-token": "x",
        "Content-Type": "application/json"
    }

    last_err = None

    if not (store_uuid and len(store_uuid) == 36):
        return {
            "status": "FAILED",
            "store_name": store_item.get("name", "未命名店家"),
            "store_id": store_id,
            "store_url": store_url,
            "total_items": 0,
            "rating": None,
            "review_count": None,
            "error": f"無效的 store_uuid: '{store_uuid}'"
        }

    for attempt in range(1, max_retries + 1):
        try:
            global_limiter.wait()
            
            payload = {"storeUuid": store_uuid, "sfNuggetCount": 24}
            resp = session.post("https://www.ubereats.com/api/getStoreV1", json=payload, headers=headers, timeout=12)
            
            if resp.status_code == 429:
                backoff = 6.0 * attempt + random.uniform(1.0, 2.0)
                global_limiter.trigger_backoff(backoff, f"getStoreV1 [{store_item.get('name')}] 429")
                last_err = "HTTP 429"
                if attempt < max_retries:
                    time.sleep(1.0 * attempt)
                continue
            elif resp.status_code in (410, 404):
                # 明確停業/下架
                schema_doc = create_inactive_store_schema(store_item, store_url, store_uuid, store_id, time_prefix, reason=f"HTTP_{resp.status_code}")
                validate_document(schema_doc)
                real_name = schema_doc["name"]
                safe_name = clean_filename(real_name)
                filename = f"{time_prefix}{store_id}_{safe_name}.json"
                file_path = os.path.join(output_dir, filename)
                with open(file_path, "w", encoding="utf-8") as f:
                    json.dump(schema_doc, f, ensure_ascii=False, indent=2)
                return {
                    "status": "INACTIVE",
                    "store_name": real_name,
                    "store_id": store_id,
                    "store_url": store_url,
                    "total_items": 0,
                    "rating": store_item.get("rating_score"),
                    "review_count": store_item.get("rating_count"),
                    "file_path": file_path,
                    "filename": filename,
                    "message": "網頁已失效"
                }
            elif resp.status_code == 200:
                res_json = resp.json()
                # 檢查是否為 410 Inactive Account
                if res_json.get("status") == "failure":
                    data_obj = res_json.get("data", {})
                    code_val = str(data_obj.get("code", ""))
                    msg_val = str(data_obj.get("message", ""))
                    if code_val in ("410", "404") or "inactive_account" in msg_val or "store_inactive" in msg_val:
                        schema_doc = create_inactive_store_schema(store_item, store_url, store_uuid, store_id, time_prefix, reason=msg_val or "inactive_account")
                        validate_document(schema_doc)
                        real_name = schema_doc["name"]
                        safe_name = clean_filename(real_name)
                        filename = f"{time_prefix}{store_id}_{safe_name}.json"
                        file_path = os.path.join(output_dir, filename)
                        with open(file_path, "w", encoding="utf-8") as f:
                            json.dump(schema_doc, f, ensure_ascii=False, indent=2)
                        return {
                            "status": "INACTIVE",
                            "store_name": real_name,
                            "store_id": store_id,
                            "store_url": store_url,
                            "total_items": 0,
                            "rating": store_item.get("rating_score"),
                            "review_count": store_item.get("rating_count"),
                            "file_path": file_path,
                            "filename": filename,
                            "message": "網頁已失效"
                        }
                    last_err = f"API failure: {code_val} {msg_val}"
                    if attempt < max_retries:
                        time.sleep(1.0 * attempt)
                    continue

                if res_json.get("status") in (None, "success") and "data" in res_json:
                    api_data = res_json.get("data", {})
                    if api_data and (api_data.get("title") or api_data.get("catalogSectionsMap")):
                        schema_doc = convert_api_data_to_schema(api_data, store_url, store_item.get("name", ""))
                        # Per-store API response timestamp; the batch start may be hours earlier.
                        schema_doc['captured_at'] = datetime.now(TW_TZ).isoformat()
                        schema_doc.update(store_id=store_id, store_uuid=store_uuid, batch_id=time_prefix.rstrip("_"))
                        validate_document(schema_doc)
                        
                        real_name = schema_doc["name"]
                        safe_name = clean_filename(real_name)
                        filename = f"{time_prefix}{store_id}_{safe_name}.json"
                        file_path = os.path.join(output_dir, filename)
                        
                        # Keep the original getStoreV1 response separate from
                        # Schema.org menus: consumers of Json/ remain compatible.
                        raw_dir = os.path.join(os.path.dirname(os.path.abspath(output_dir)), "api_raw")
                        os.makedirs(raw_dir, exist_ok=True)
                        raw_path = os.path.join(raw_dir, filename)
                        with open(raw_path, "w", encoding="utf-8") as raw_file:
                            json.dump(res_json, raw_file, ensure_ascii=False, indent=2)
                        with open(file_path, "w", encoding="utf-8") as f:
                            json.dump(schema_doc, f, ensure_ascii=False, indent=2)

                        sections = schema_doc.get("hasMenu", {}).get("hasMenuSection", [])
                        total_items = sum(len(sec.get("hasMenuItem", [])) for sec in sections)
                        rating_val = schema_doc.get("aggregateRating", {}).get("ratingValue")
                        rev_cnt = schema_doc.get("aggregateRating", {}).get("reviewCount")
                        
                        return {
                            "status": "SUCCESS",
                            "store_name": real_name,
                            "store_id": store_id,
                            "store_url": store_url,
                            "total_items": total_items,
                            "rating": rating_val,
                            "review_count": rev_cnt,
                            "file_path": file_path,
                            "filename": filename,
                            "api_raw_path": raw_path
                        }
                last_err = "API 回傳缺少店家資料"
            else:
                last_err = f"API 狀態碼 {resp.status_code}"

        except Exception as e:
            last_err = str(e)

        if attempt < max_retries:
            time.sleep(1.0 * attempt)

    return {
        "status": "FAILED",
        "store_name": store_item.get("name", "未命名店家"),
        "store_id": store_id,
        "store_url": store_url,
        "total_items": 0,
        "rating": None,
        "review_count": None,
        "error": last_err
    }


def crawl_stores_with_watchdog(stores_to_crawl: list, output_dir: str, time_prefix: str, workers: int = 5) -> list:
    """
    執行多線程並發採集並配備看門狗進度監控
    """
    final_results = {}
    pending_stores = list(stores_to_crawl)
    total_total = len(stores_to_crawl)
    
    current_pass = 1
    max_passes = 2
    
    while pending_stores and current_pass <= max_passes:
        num_pending = len(pending_stores)
        active_workers = workers if current_pass == 1 else 2
        pass_name = "第一輪原生 API 高速採集" if current_pass == 1 else f"第 {current_pass} 輪補爬隊列"
        
        print(f"\n=======================================================", flush=True)
        print(f"🔄 【{pass_name}】待採集: {num_pending} 間 / 總數: {total_total} 間 | 並發執行緒: {active_workers}", flush=True)
        print(f"=======================================================", flush=True)
        
        failed_this_round = []
        
        with ThreadPoolExecutor(max_workers=active_workers) as executor:
            future_to_store = {
                executor.submit(fetch_single_store, store, output_dir, time_prefix, 3): store
                for store in pending_stores
            }
            
            for idx, future in enumerate(as_completed(future_to_store), 1):
                store_item = future_to_store[future]
                try:
                    res = future.result()
                except Exception as e:
                    res = {
                        "status": "FAILED",
                        "store_name": store_item.get("name", "未命名店家"),
                        "store_id": get_md5_hash(store_item["store_url"]),
                        "store_url": store_item["store_url"],
                        "total_items": 0,
                        "rating": None,
                        "review_count": None,
                        "error": str(e)
                    }

                store_id = res["store_id"]
                
                if res["status"] == "SUCCESS":
                    final_results[store_id] = res
                    status_icon = "✅"
                    items_info = f"{res['total_items']} 道商品"
                    rating_info = f"⭐ {res['rating']} ({res['review_count']}則)" if res['rating'] else "暫無評分"
                    print(f"[{idx:>3}/{num_pending}] {status_icon} {res['store_name'][:24]:<24} | {items_info:<10} | {rating_info:<14} | {res['filename']}", flush=True)
                elif res["status"] == "INACTIVE":
                    final_results[store_id] = res
                    status_icon = "⚠️"
                    print(f"[{idx:>3}/{num_pending}] {status_icon} {res['store_name'][:24]:<24} | ⚠️ 網頁已失效 (已產出停業快照)", flush=True)
                else:
                    final_results[store_id] = res
                    failed_this_round.append(store_item)
                    status_icon = "❌"
                    print(f"[{idx:>3}/{num_pending}] {status_icon} {res['store_name'][:24]:<24} | 失敗: {res.get('error', '未知錯誤')}", flush=True)

        if failed_this_round and current_pass < max_passes:
            print(f"\n⚠️ 本輪有 {len(failed_this_round)} 間店家未成功，等待 3 秒後啟動補爬...", flush=True)
            time.sleep(3)
            pending_stores = failed_this_round
            current_pass += 1
        else:
            break
    return list(final_results.values())
