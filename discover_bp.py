from __future__ import annotations

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import logging
import math
import os
import threading
import time
from typing import Any, Callable
from urllib.parse import quote

from flask import Blueprint, jsonify, request

from studio_gemini_v11 import (
    DEFAULT_GEMINI_MODEL,
    FALLBACK_GEMINI_MODELS,
    LOCAL_SEARCH_PROFILES,
    _google_maps_url,
    _is_grounding_enabled,
    _safe_url,
)

logger = logging.getLogger("route-studio-discover")


def _extract_json_object(raw_text: str) -> dict[str, Any] | None:
    text = (raw_text or "").strip()
    if text.startswith("```"):
        lines = [ln for ln in text.splitlines() if not ln.strip().startswith("```")]
        text = "\n".join(lines).strip()
    try:
        parsed = json.loads(text)
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        return None

CACHE_TTL_SEC = 6 * 3600  # 6 小時記憶體快取，避免重複切換視角消耗額度
MAX_DISPLAY_PICKS = 12
MAX_DISPLAY_ATTRACTIONS = 4  # 顯示的 12 張推薦卡中，景點最多 4 個，其餘以美食／咖啡為主
MAX_TOTAL_POOL = 30


class _DiscoverCache:
    def __init__(self, ttl_sec: int = CACHE_TTL_SEC, max_entries: int = 120) -> None:
        self._ttl = ttl_sec
        self._max = max_entries
        self._store: dict[str, tuple[float, dict[str, Any]]] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> dict[str, Any] | None:
        now = time.monotonic()
        with self._lock:
            item = self._store.get(key)
            if not item:
                return None
            exp, val = item
            if now >= exp:
                self._store.pop(key, None)
                return None
            return val

    def set(self, key: str, val: dict[str, Any]) -> None:
        now = time.monotonic()
        with self._lock:
            if len(self._store) >= self._max:
                expired = [k for k, (e, _) in self._store.items() if now >= e]
                for k in expired:
                    self._store.pop(k, None)
                if len(self._store) >= self._max:
                    oldest_key = next(iter(self._store))
                    self._store.pop(oldest_key, None)
            self._store[key] = (now + self._ttl, val)


class _SimpleRateLimiter:
    def __init__(self, max_requests: int = 20, window_sec: int = 60) -> None:
        self._max = max_requests
        self._window = window_sec
        self._buckets: dict[str, list[float]] = defaultdict(list)
        self._lock = threading.Lock()

    def allow(self, key: str) -> bool:
        now = time.monotonic()
        cutoff = now - self._window
        with self._lock:
            if len(self._buckets) > 500:
                stale = [k for k, v in self._buckets.items() if not v or v[-1] <= cutoff]
                for k in stale:
                    self._buckets.pop(k, None)
            events = [t for t in self._buckets[key] if t > cutoff]
            if len(events) >= self._max:
                self._buckets[key] = events
                return False
            events.append(now)
            self._buckets[key] = events
            return True


_discover_cache = _DiscoverCache()
_discover_limiter = _SimpleRateLimiter(max_requests=20, window_sec=60)


def _compute_rank_score(rating: float | None, review_count: int | None, hot_bonus: float = 0.0) -> float:
    """綜合評分（滿分 100）＋評論熱度（對數加權滿分 25）＋視角熱度加權。"""
    r = float(rating) if isinstance(rating, (int, float)) and 0 < float(rating) <= 5.0 else 4.2
    c = int(review_count) if isinstance(review_count, (int, float)) and int(review_count) > 0 else 120
    heat = min(25.0, math.log10(max(1, c)) * 5.2)
    return round(r * 20.0 + heat + hot_bonus, 2)


def _infer_category(raw_cat: str, name: str) -> str:
    low = f"{raw_cat} {name}".lower()
    if any(k in low for k in ("cafe", "coffee", "咖啡", "茶", "甜點", "烘焙", "bakery", "dessert")):
        return "cafe"
    if any(k in low for k in ("shop", "mall", "market", "購物", "百貨", "商場", "商店街", "outlet")):
        return "shopping"
    if any(k in low for k in ("food", "restaurant", "拉麵", "燒肉", "壽司", "美食", "餐廳", "小吃", "夜市", "市場", "食堂", "火鍋", "湯", "麵", "飯")):
        return "food"
    return "attraction"


def _fetch_places_pool(
    cities: list[str],
    locale: str,
    perspective: str,
    place_fn: Callable[..., Any] | None,
) -> list[dict[str, Any]]:
    """透過 Google Places API 並行抓取多分類真實地點與評分／熱度。"""
    if not callable(place_fn) or not cities:
        return []

    profile = LOCAL_SEARCH_PROFILES.get(locale, LOCAL_SEARCH_PROFILES["GLOBAL"])
    food_kw = profile["places_food_kw"] if perspective == "local" else "必吃 美食 餐廳"
    tasks: list[tuple[str, str, Callable[[], Any]]] = []
    for city in cities[:3]:
        tasks.append((city, "food", lambda c=city, kw=food_kw: place_fn(f"{c} {kw}", max_results=8)))
        tasks.append((city, "cafe", lambda c=city: place_fn(f"{c} 人氣咖啡廳 甜點 下午茶", max_results=5)))
        tasks.append((city, "attraction", lambda c=city: place_fn(f"{c} 熱門景點 必去地標", max_results=4)))
        tasks.append((city, "shopping", lambda c=city: place_fn(f"{c} 夜市 美食商圈", max_results=4)))

    collected: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=min(6, len(tasks))) as pool:
        fmap = {pool.submit(fn): (city, cat) for city, cat, fn in tasks}
        try:
            for fut in as_completed(fmap, timeout=12.0):
                city, default_cat = fmap[fut]
                try:
                    res = fut.result()
                    if not isinstance(res, dict) or res.get("error"):
                        continue
                    for idx, p in enumerate(res.get("places") or []):
                        if not isinstance(p, dict):
                            continue
                        raw_display = p.get("displayName")
                        if isinstance(raw_display, dict):
                            name = str(raw_display.get("text") or "").strip()
                        else:
                            name = str(p.get("name") or raw_display or "").strip()
                        if not name:
                            continue
                        rating = p.get("rating")
                        reviews = p.get("userRatingCount") or p.get("user_ratings_total")
                        addr = str(p.get("address") or p.get("formattedAddress") or "").strip()
                        loc = p.get("location") if isinstance(p.get("location"), dict) else {}
                        lat = p.get("lat") if p.get("lat") is not None else loc.get("latitude")
                        lng = p.get("lng") if p.get("lng") is not None else loc.get("longitude")
                        map_url = _safe_url(p.get("googleMapsUri") or p.get("google_maps_uri"), _google_maps_url(city, name))
                        cat = _infer_category(default_cat, name)
                        collected.append({
                            "id": f"pl_{city}_{abs(hash(name)) % 1000000}_{idx}",
                            "city": city,
                            "name": name[:80],
                            "local_name": str(p.get("local_name") or "")[:80],
                            "category": cat,
                            "est_hours": 1.5 if cat in ("food", "cafe") else 2.0,
                            "indoor": cat in ("food", "cafe", "shopping"),
                            "slots": ["lunch", "dinner"] if cat == "food" else (["afternoon"] if cat in ("cafe", "shopping") else ["morning", "afternoon"]),
                            "area": city,
                            "rating": round(float(rating), 1) if isinstance(rating, (int, float)) and float(rating) > 0 else None,
                            "review_count": int(reviews) if isinstance(reviews, (int, float)) and int(reviews) > 0 else None,
                            "sourceTag": f"Google ★{round(float(rating), 1)}" if isinstance(rating, (int, float)) and float(rating) > 0 else "Google Places",
                            "address": addr[:180],
                            "map_url": map_url,
                            "lat": lat,
                            "lng": lng,
                            "desc": addr[:90] if addr else f"{city}高人氣推薦地點。",
                            "rank_score": _compute_rank_score(rating, reviews, hot_bonus=8.0 if cat in ("food", "cafe") else 2.0),
                        })
                except Exception:
                    continue
        except TimeoutError:
            logger.info("Discover Places 預抓超過 12 秒，使用已取回地點繼續排名。")
    return collected


def _fetch_gemini_picks(
    country: str,
    cities: list[str],
    locale: str,
    perspective: str,
    genai_client: Any | None,
    model_name: str | None,
) -> list[dict[str, Any]]:
    """呼叫 Gemini 低階模型依國家視角（在地人高流量社群 vs 台灣 PTT/Dcard/Threads）產出 16~20 筆高評分熱門推薦。"""
    if genai_client is None or not cities:
        return []

    profile = LOCAL_SEARCH_PROFILES.get(locale, LOCAL_SEARCH_PROFILES["GLOBAL"])
    model = (
        (model_name or "").strip()
        or os.environ.get("GEMINI_ESTIMATE_MODEL", "").strip()
        or os.environ.get("GEMINI_MODEL", "").strip()
        or DEFAULT_GEMINI_MODEL
    )
    grounding_on = _is_grounding_enabled()
    cities_str = "、".join(cities[:4])

    perspective_guide = (
        f"請以「在地人視角」參考 {profile['platforms']}（當地關鍵字：{profile['native_kw']}），挑選當地人真正愛去的高評分餐廳、咖啡廳、私房與經典景點，並附上當地原文店名（local_name）。"
        if perspective == "local"
        else "請以「台灣觀光客視角」參考 PTT、Dcard、Threads、台灣部落客與 IG 中文攻略，挑選台灣旅人口碑極佳、討論度高的必訪景點與必吃美食（亦保留原文店名 local_name）。"
    )

    prompt = (
        f"請針對「{country}：{cities_str}」，依評分與近期討論熱度推薦 **16 至 20 個**地點，**請以美食餐廳（food）與咖啡甜點（cafe）為主（合計至少 12～14 個），景點（attraction）最多不超過 4 個**。\n"
        f"{perspective_guide}\n"
        "僅輸出合法 JSON 物件，不得包含 Markdown 圍欄或額外說明，格式為：\n"
        '{"items": [{"city": "城市名", "name": "繁中名稱", "local_name": "原文名稱", "category": "attraction|food|cafe|shopping", "est_hours": 1.5, "indoor": true, "area": "區域", "rating": 4.6, "review_count": 1800, "sourceTag": "來源標籤(如 Tabelog 3.7 / Threads 熱議 / Naver 好評)", "address": "簡短地址或區域", "desc": "25–45字繁中亮點介紹"}]}\n'
    )

    try:
        from google.genai import types as genai_types
    except Exception:
        genai_types = None

    candidate_models = []
    for m in (model, *FALLBACK_GEMINI_MODELS):
        if m and m not in candidate_models:
            candidate_models.append(m)

    for try_model in candidate_models:
        cfgs: list[dict[str, Any]] = []
        base = {"temperature": 0.4, "max_output_tokens": 3072, "response_mime_type": "application/json"}
        if grounding_on:
            cfgs.append({**base, "tools": [{"google_search": {}}]})
        cfgs.append(base)

        for cfg_dict in cfgs:
            try:
                cfg_obj = genai_types.GenerateContentConfig(**cfg_dict) if genai_types is not None else cfg_dict
                resp = genai_client.models.generate_content(model=try_model, contents=prompt, config=cfg_obj)
                parsed = _extract_json_object(getattr(resp, "text", "") or "")
                raw_items = (parsed or {}).get("items") if isinstance(parsed, dict) else None
                if not isinstance(raw_items, list) or not raw_items:
                    continue
                out: list[dict[str, Any]] = []
                for idx, it in enumerate(raw_items[:24]):
                    if not isinstance(it, dict):
                        continue
                    name = str(it.get("name") or "").strip()[:80]
                    city = str(it.get("city") or cities[0]).strip()[:40]
                    if not name:
                        continue
                    local_name = str(it.get("local_name") or "").strip()[:80]
                    cat = _infer_category(str(it.get("category") or "attraction"), name)
                    rating = it.get("rating")
                    reviews = it.get("review_count")
                    out.append({
                        "id": f"ai_{city}_{abs(hash(name)) % 1000000}_{idx}",
                        "city": city,
                        "name": name,
                        "local_name": local_name,
                        "category": cat,
                        "est_hours": float(it.get("est_hours") or 1.5),
                        "indoor": bool(it.get("indoor", cat in ("food", "cafe", "shopping"))),
                        "slots": ["lunch", "dinner"] if cat == "food" else (["afternoon"] if cat in ("cafe", "shopping") else ["morning", "afternoon"]),
                        "area": str(it.get("area") or city)[:40],
                        "rating": round(float(rating), 1) if isinstance(rating, (int, float)) and 0 < float(rating) <= 5.0 else 4.4,
                        "review_count": int(reviews) if isinstance(reviews, (int, float)) and int(reviews) > 0 else 500,
                        "sourceTag": str(it.get("sourceTag") or ("在地熱議" if perspective == "local" else "台灣口碑"))[:30],
                        "address": str(it.get("address") or "")[:180],
                        "map_url": _google_maps_url(city, name, local_name or None),
                        "desc": str(it.get("desc") or f"{city}高人氣推薦地點。")[:120],
                        "rank_score": _compute_rank_score(rating, reviews, hot_bonus=6.5 if cat in ("food", "cafe") else 1.5),
                    })
                if out:
                    return out
            except Exception as exc:
                logger.warning("Discover Gemini model=%s failed: %s", try_model, exc)
                continue
    return []


def discover_ranked_places(
    payload: dict[str, Any],
    genai_client: Any | None = None,
    model_name: str | None = None,
    place_fn: Callable[..., Any] | None = None,
) -> dict[str, Any]:
    """整合 Places API、Gemini 視角推薦與備援種子清單，依評分與熱度排名：前 12 項顯示，其餘預存於 reserve_pool。"""
    country = str(payload.get("country") or "日本").strip()[:40]
    locale = str(payload.get("locale_profile") or "JP").strip().upper()[:16]
    perspective = "tw_tourist" if payload.get("search_perspective") == "tw_tourist" else "local"
    force_refresh = bool(payload.get("force_refresh", False))
    raw_cities = payload.get("cities") if isinstance(payload.get("cities"), list) else []
    cities = list(dict.fromkeys(str(c).strip()[:40] for c in raw_cities if str(c).strip()))[:4]
    if not cities:
        cities = ["東京"]

    cache_key = f"{country}|{locale}|{perspective}|{','.join(cities)}"
    if not force_refresh:
        cached = _discover_cache.get(cache_key)
        if cached is not None:
            return {**cached, "cached": True}

    # 並行執行 Places API（最多 14 秒）與 Gemini 視角推薦（最多 22 秒）
    places_items: list[dict[str, Any]] = []
    ai_items: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_places = pool.submit(_fetch_places_pool, cities, locale, perspective, place_fn)
        f_ai = pool.submit(_fetch_gemini_picks, country, cities, locale, perspective, genai_client, model_name)
        try:
            places_items = f_places.result(timeout=14.0)
        except Exception:
            places_items = []
        try:
            ai_items = f_ai.result(timeout=22.0)
        except Exception:
            ai_items = []

    # 合併前端種子備援（若線上 API 暫時未回傳足夠數量，確保依然豐富）
    seed_items: list[dict[str, Any]] = []
    for s in (payload.get("seed_picks") or [])[:30]:
        if not isinstance(s, dict) or not s.get("name"):
            continue
        seed_items.append({
            **s,
            "rating": s.get("rating") or 4.5,
            "review_count": s.get("review_count") or 800,
            "rank_score": _compute_rank_score(s.get("rating") or 4.5, s.get("review_count") or 800, hot_bonus=0.0),
        })

    # 依名稱去重（優先保留有真實 rating / local_name 的版本）
    merged_by_key: dict[str, dict[str, Any]] = {}
    for item in [*places_items, *ai_items, *seed_items]:
        norm_key = f"{item.get('city','')}::{str(item.get('name','')).strip().lower()}"
        existing = merged_by_key.get(norm_key)
        if existing is None or float(item.get("rank_score", 0)) > float(existing.get("rank_score", 0)):
            if existing and not item.get("local_name") and existing.get("local_name"):
                item["local_name"] = existing["local_name"]
            if existing and not item.get("desc") and existing.get("desc"):
                item["desc"] = existing["desc"]
            merged_by_key[norm_key] = item

    # 依評分與熱度綜合排名，並嚴格控管前 12 張顯示卡中：美食／咖啡為主、景點最多不超過 4 個，其餘全數預存進 reserve_pool
    ranked = sorted(
        merged_by_key.values(),
        key=lambda x: (
            1 if x.get("category") in ("food", "cafe") else 0,
            float(x.get("rank_score", 0)),
            float(x.get("rating") or 0),
            int(x.get("review_count") or 0),
        ),
        reverse=True,
    )[:MAX_TOTAL_POOL]

    display_picks: list[dict[str, Any]] = []
    reserve_pool: list[dict[str, Any]] = []
    attraction_shown = 0
    for item in ranked:
        is_attr = item.get("category") == "attraction"
        if len(display_picks) < MAX_DISPLAY_PICKS and (not is_attr or attraction_shown < MAX_DISPLAY_ATTRACTIONS):
            display_picks.append(item)
            if is_attr:
                attraction_shown += 1
        else:
            reserve_pool.append(item)

    result = {
        "country": country,
        "cities": cities,
        "perspective": perspective,
        "total_found": len(ranked),
        "display_picks": display_picks,
        "reserve_pool": reserve_pool,
        "cached": False,
    }
    if places_items or ai_items:
        _discover_cache.set(cache_key, result)
    return result


def create_discover_blueprint(
    genai_client: Any | None = None,
    model_name: str | None = None,
    place_fn: Callable[..., Any] | None = None,
    auth_decorator: Callable[[Callable[..., Any]], Callable[..., Any]] | None = None,
) -> Blueprint:
    bp = Blueprint("discover_bp", __name__)

    def _discover_view():
        client_ip = (request.remote_addr or "unknown").strip()
        if not _discover_limiter.allow(client_ip):
            return jsonify({"error": "RATE_LIMITED", "message": "探索請求過於頻繁，請稍候再試。"}), 429
        payload = request.get_json(silent=True)
        if not isinstance(payload, dict):
            return jsonify({"error": "INVALID_JSON_BODY", "message": "Invalid JSON object."}), 400
        return jsonify(
            discover_ranked_places(
                payload,
                genai_client=genai_client,
                model_name=model_name,
                place_fn=place_fn,
            )
        ), 200

    if callable(auth_decorator):
        _discover_view = auth_decorator(_discover_view)

    bp.add_url_rule("/api/studio/discover", "post_studio_discover", _discover_view, methods=["POST"])
    return bp


discover_bp = create_discover_blueprint()
