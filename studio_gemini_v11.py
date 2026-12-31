from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request, urlopen

logger = logging.getLogger("route-studio-gemini")

DEFAULT_GEMINI_MODEL = "gemini-2.5-flash-lite"
FALLBACK_GEMINI_MODELS = ("gemini-2.5-flash-lite", "gemini-2.5-flash")
DEFAULT_MAX_OUTPUT_TOKENS = 6144


def _get_max_output_tokens() -> int:
    try:
        val = int(os.environ.get("STUDIO_MAX_OUTPUT_TOKENS", str(DEFAULT_MAX_OUTPUT_TOKENS)))
        return max(512, min(8192, val))
    except ValueError:
        return DEFAULT_MAX_OUTPUT_TOKENS


def _is_grounding_enabled() -> bool:
    return os.environ.get("STUDIO_ENABLE_GROUNDING", "false").strip().lower() in {"1", "true", "yes", "on"}

TIER_META = {
    "budget": {
        "label": "小資經濟版",
        "transit": "以地鐵、JR／公車與步行為主，善用交通一日券或 IC 卡節省車資。",
        "dining": "優先安排在地市場、口碑排隊小吃與高 CP 值食堂。",
    },
    "standard": {
        "label": "標準均衡版",
        "transit": "以鐵路與地鐵為主，長距離或提行李時適度搭配計程車省力。",
        "dining": "均衡安排特色名店、午茶咖啡廳與舒適晚餐餐廳。",
    },
    "luxury": {
        "label": "豪華享受版",
        "transit": "優先建議包車／專車或計程車點對點接駁，減少轉乘與步行負擔。",
        "dining": "預留充裕用餐時間，適合提前預約米其林、懷石或景觀餐酒館。",
    },
}

WEEKDAY_ZH = {1: "週一", 2: "週二", 3: "週三", 4: "週四", 5: "週五", 6: "週六", 7: "週日"}


def _load_local_env() -> None:
    """獨立沙盒模式下若存在 .env，讀取尚未設定的環境變數。"""
    env_path = Path(__file__).resolve().parent / ".env"
    if not env_path.exists():
        return
    try:
        for raw_line in env_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            key = key.strip()
            val = val.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = val
    except OSError:
        pass


def _safe_url(url: str | None, fallback: str) -> str:
    if not isinstance(url, str):
        return fallback
    cleaned = url.strip()
    if cleaned.startswith(("https://", "http://")) and len(cleaned) <= 2048:
        return cleaned
    return fallback


def _sanitize_gemini_output(parsed: dict[str, Any], country: str) -> dict[str, Any]:
    """嚴格清洗 Gemini 回傳的結構與連結，防止無效協議或超長字串流入前端。"""
    raw_table = parsed.get("summary_table") if isinstance(parsed.get("summary_table"), list) else []
    summary_table = []
    for row in raw_table[:30]:
        if not isinstance(row, dict):
            continue
        summary_table.append({
            "day": str(row.get("day") or "")[:24],
            "date": str(row.get("date") or "")[:40],
            "city": str(row.get("city") or "")[:40],
            "morning": str(row.get("morning") or "自由散策")[:120],
            "lunch": str(row.get("lunch") or "彈性用餐")[:120],
            "afternoon": str(row.get("afternoon") or "自由散策")[:120],
            "dinner_night": str(row.get("dinner_night") or "彈性用餐")[:120],
            "transport_focus": str(row.get("transport_focus") or "")[:140],
        })

    raw_guides = parsed.get("daily_guides") if isinstance(parsed.get("daily_guides"), list) else []
    daily_guides = []
    for g in raw_guides[:30]:
        if not isinstance(g, dict):
            continue
        city = str(g.get("city") or "")[:40]
        raw_places = g.get("places") if isinstance(g.get("places"), list) else []
        places = []
        for pl in raw_places[:20]:
            if not isinstance(pl, dict):
                continue
            name = str(pl.get("name") or "")[:80]
            local_name = str(pl.get("local_name") or "")[:80]
            places.append({
                "name": name,
                "local_name": local_name,
                "category": str(pl.get("category") or "attraction")[:24],
                "address": str(pl.get("address") or "請見地圖連結")[:180],
                "phone": str(pl.get("phone") or "請於地圖連結查詢最新電話")[:80],
                "map_url": _safe_url(pl.get("map_url"), _google_maps_url(city, name, local_name or None)),
                "info_url": _safe_url(pl.get("info_url"), _google_info_url(country, city, name, local_name or None)),
                "note": str(pl.get("note") or "")[:160],
            })
        raw_tips = g.get("tips") if isinstance(g.get("tips"), list) else []
        daily_guides.append({
            "day": int(g.get("day", len(daily_guides) + 1)) if str(g.get("day", "")).isdigit() else len(daily_guides) + 1,
            "date": str(g.get("date") or "")[:40],
            "city": city,
            "title": str(g.get("title") or f"Day {len(daily_guides) + 1}・{city}")[:100],
            "narrative": str(g.get("narrative") or "")[:2000],
            "transit_guide": str(g.get("transit_guide") or "")[:1000],
            "tips": [str(t)[:260] for t in raw_tips[:8] if t],
            "places": places,
        })

    raw_notes = parsed.get("general_notes") if isinstance(parsed.get("general_notes"), list) else []
    general_notes = [str(n)[:240] for n in raw_notes[:10] if n]
    return {
        "summary_table": summary_table,
        "daily_guides": daily_guides,
        "general_notes": general_notes,
    }


def _google_maps_url(city: str, name: str, local_name: str | None = None) -> str:
    query = f"{local_name or name} {city}".strip()
    return f"https://www.google.com/maps/search/?api=1&query={quote(query)}"


def _google_info_url(country: str, city: str, name: str, local_name: str | None = None) -> str:
    query = f"{city} {local_name or name} {country} 官網 營業時間".strip()
    return f"https://www.google.com/search?q={quote(query)}"


def _build_fallback_narrative(payload: dict[str, Any], model: str, reason: str) -> dict[str, Any]:
    """當無可用 Gemini Client 或外部 API 逾時時，依排程結果產出完整結構化範本。"""
    country = str(payload.get("country") or "日本")
    tier = str(payload.get("active_tier") or "standard")
    tier_info = TIER_META.get(tier, TIER_META["standard"])
    plan_resp = payload.get("plan_response") or {}
    tier_plan = ((plan_resp.get("plans") or {}).get(tier)) or {}
    days = tier_plan.get("days") or []
    luggage_segments = plan_resp.get("luggage_segments") or []
    luggage_by_day = {int(seg.get("day_index", 0)): seg for seg in luggage_segments if isinstance(seg, dict)}

    cand_by_id: dict[str, dict[str, Any]] = {}
    for c in payload.get("candidates") or []:
        if isinstance(c, dict) and c.get("place_id"):
            cand_by_id[str(c["place_id"])] = c

    place_hints: dict[str, dict[str, Any]] = {}
    hints_by_city: dict[str, list[dict[str, Any]]] = {}
    for h in payload.get("place_hints") or []:
        if isinstance(h, dict) and h.get("name"):
            place_hints[str(h["name"])] = h
            h_city = str(h.get("city") or "")
            if h_city:
                hints_by_city.setdefault(h_city, []).append(h)

    used_hint_names: set[str] = set()
    summary_table: list[dict[str, str]] = []
    daily_guides: list[dict[str, Any]] = []

    for d in days:
        day_num = int(d.get("day", 1))
        date_str = str(d.get("date") or "")
        wk = WEEKDAY_ZH.get(int(d.get("weekday", 1)), "")
        city = str(d.get("city") or "")
        slots = d.get("slots") or {}

        places_out: list[dict[str, str]] = []
        seen_ids: set[str] = set()
        slot_names: dict[str, list[str]] = {k: [] for k in ("morning", "lunch", "afternoon", "dinner", "night")}

        for sk in ("morning", "lunch", "afternoon", "dinner", "night"):
            for item in slots.get(sk) or []:
                if not isinstance(item, dict):
                    continue
                pid = str(item.get("place_id") or "")
                name = str(item.get("name") or "")
                if name:
                    slot_names[sk].append(name)
                    used_hint_names.add(name)
                if pid in seen_ids:
                    continue
                seen_ids.add(pid)
                cand = cand_by_id.get(pid, {})
                hint = place_hints.get(name, {})
                local_name = str(cand.get("local_name") or hint.get("local_name") or "")
                address = str(hint.get("address") or f"{city}（{cand.get('area_tag') or '市區'}，詳見 Google Maps）")
                phone = str(hint.get("phone") or "請透過下方連結確認最新聯絡電話與營業狀態")
                places_out.append({
                    "name": name,
                    "local_name": local_name,
                    "category": str(item.get("category") or "attraction"),
                    "address": address,
                    "phone": phone,
                    "map_url": _safe_url(hint.get("map_url"), _google_maps_url(city, name, local_name or None)),
                    "info_url": _safe_url(hint.get("info_url"), _google_info_url(country, city, name, local_name or None)),
                    "note": str(item.get("why_picked") or ""),
                })

        # 若該日排入項目少於 3 個（例如 Day 2 之後），自動從同城推薦庫補齊景點與美食，確保每天皆有完整安排
        city_pool = [h for h in hints_by_city.get(city, []) if str(h.get("name") or "") not in used_hint_names]
        for h in city_pool:
            if len(places_out) >= 3:
                break
            h_name = str(h.get("name") or "")
            h_cat = str(h.get("category") or "attraction")
            h_local = str(h.get("local_name") or "")
            used_hint_names.add(h_name)
            target_slot = "lunch" if h_cat == "food" and not slot_names["lunch"] else (
                "afternoon" if h_cat in ("cafe", "shopping") and not slot_names["afternoon"] else (
                    "morning" if not slot_names["morning"] else (
                        "afternoon" if not slot_names["afternoon"] else "dinner"
                    )
                )
            )
            slot_names[target_slot].append(h_name)
            places_out.append({
                "name": h_name,
                "local_name": h_local,
                "category": h_cat,
                "address": str(h.get("address") or f"{city}市區（詳見 Google Maps）"),
                "phone": str(h.get("phone") or "請透過下方連結確認最新聯絡電話"),
                "map_url": _safe_url(h.get("map_url"), _google_maps_url(city, h_name, h_local or None)),
                "info_url": _safe_url(h.get("info_url"), _google_info_url(country, city, h_name, h_local or None)),
                "note": f"依{tier_info['label']}動線補齊推薦",
            })

        def _fmt_slot(keys: list[str], fallback_txt: str) -> str:
            joined = "、".join(n for k in keys for n in slot_names.get(k, []))
            return joined if joined else fallback_txt

        seg = luggage_by_day.get(day_num)
        transit_focus = (
            f"跨城移動：{seg.get('from_city')} → {seg.get('to_city')}（預留 {seg.get('luggage_buffer_hours', 0.5)}h 行李緩衝）"
            if seg
            else f"{city}市區移動（{tier_info['label']}）"
        )

        summary_table.append({
            "day": f"Day {day_num}",
            "date": f"{date_str}（{wk}）" if wk else date_str,
            "city": city,
            "morning": _fmt_slot(["morning"], f"{city}經典街區散策"),
            "lunch": _fmt_slot(["lunch"], f"{city}在地人氣午餐"),
            "afternoon": _fmt_slot(["afternoon"], f"{city}特色商圈／咖啡午茶"),
            "dinner_night": _fmt_slot(["dinner", "night"], f"{city}口碑晚餐與夜景"),
            "transport_focus": transit_focus,
        })

        if places_out:
            place_names = " → ".join(p["name"] for p in places_out)
            narrative = (
                f"第 {day_num} 天以「{city}」為主軸，建議順遊動線為：{place_names}。"
                f"整體依「{tier_info['label']}」節奏配置，{tier_info['dining']}"
            )
        else:
            narrative = (
                f"第 {day_num} 天於「{city}」建議上午安排經典地標散策、中午品嚐在地人氣料理、"
                f"下午逛特色商圈或咖啡廳歇腳，晚間安排口碑餐廳與夜景散步。"
            )

        if seg:
            transit_guide = (
                f"本日包含跨城移動（{seg.get('from_city')} → {seg.get('to_city')}），{seg.get('note', '')}；"
                f"抵達市區後{tier_info['transit']}"
            )
        else:
            transit_guide = f"{city}市區內移動：{tier_info['transit']}"

        tips = [
            "建議出發前 15 分鐘於地圖 App 確認即時班次與步行出口，避免尖峰時段候車過久。",
            "熱門餐廳與體驗展館建議提前線上預約，並保留原文店名方便現場核對與導航。",
        ]
        if d.get("rain_fallback_ids"):
            tips.append("本日已備妥室內雨備景點，若遇天候不佳可直接對調戶外行程。")

        daily_guides.append({
            "day": day_num,
            "date": f"{date_str}（{wk}）" if wk else date_str,
            "city": city,
            "title": f"Day {day_num}・{city}深度動線",
            "narrative": narrative,
            "transit_guide": transit_guide,
            "tips": tips,
            "places": places_out,
        })

    return {
        "source": "fallback_template",
        "model": model,
        "fallback_reason": reason,
        "summary_table": summary_table,
        "daily_guides": daily_guides,
        "general_notes": [
            f"本行程採「{tier_info['label']}」節奏規劃，跨城移動日建議預留 30–60 分鐘寄放行李或轉運緩衝。",
            "所有景點與餐廳之公休日、最後點餐時間與電話可能隨季節異動，出發前請透過每筆卡片的連結再次確認。",
        ],
    }


def _build_gemini_prompt(payload: dict[str, Any]) -> str:
    country = payload.get("country", "日本")
    tier = payload.get("active_tier", "standard")
    tier_info = TIER_META.get(tier, TIER_META["standard"])
    perspective = payload.get("search_perspective", "local")
    locale_profile = payload.get("locale_profile", "JP")
    plan_resp = payload.get("plan_response") or {}
    tier_plan = ((plan_resp.get("plans") or {}).get(tier)) or {}

    compact_input = {
        "country": country,
        "locale_profile": locale_profile,
        "budget_tier": tier,
        "budget_label": tier_info["label"],
        "budget_style": f"交通：{tier_info['transit']} 餐飲：{tier_info['dining']}",
        "perspective": "在地人社群視角（保留原文店名）" if perspective == "local" else "台灣觀光客視角",
        "stops": (payload.get("stops") or [])[:20],
        "luggage_segments": (plan_resp.get("luggage_segments") or [])[:20],
        "days": [
            {"day": d.get("day"), "date": d.get("date"), "weekday": d.get("weekday"), "city": d.get("city")}
            for d in (tier_plan.get("days") or [])[:30]
            if isinstance(d, dict)
        ],
        "user_must_visit_places": [
            {
                "name": str(c.get("name") or "")[:80],
                "local_name": str(c.get("local_name") or "")[:80] if c.get("local_name") else None,
                "city": str(c.get("city") or "")[:40],
                "category": str(c.get("category") or "attraction")[:24],
                "pinned_day": c.get("pinned_day"),
                "pinned_slot": c.get("pinned_slot"),
                "pinned_time_note": c.get("pinned_time_note"),
            }
            for c in (payload.get("candidates") or [])[:60]
            if isinstance(c, dict)
        ],
    }

    days_list = (tier_plan.get("days") or [])[:30]
    concise_rule = (
        "- 本行程超過 10 天，請將每日 narrative 控制在 80–120 字重點描述，確保完整輸出合法 JSON 不中斷。\n"
        if len(days_list) > 10
        else "- 每日 narrative 請撰寫 120–200 字具體且生動的行程導覽（含動線順序原因、建議停留時長、必吃必看亮點）。\n"
    )

    return (
        "你是一位資深且熟悉當地的繁體中文（台灣用語）專業旅遊動線規劃師。請根據下方使用者的國家、多城市天數、預算版本、交通方式與「使用者手動必去清單（user_must_visit_places）」，"
        "從頭到尾完整設計整趟旅程「Day 1 到最後一天」的豐富行程，產出：\n"
        "1. 簡易行程安排表（summary_table）\n"
        "2. 每日詳細文字行程、具體交通路線與轉乘指南、實用注意點，以及當日景點與美食的聯絡地址、電話與連結（daily_guides）\n"
        "核心規劃原則：\n"
        "- **完全不受限於少數預設景點！**請運用你對該城市各區域的深度認識，主動規劃多元且具代表性的在地景點、人氣餐廳、特色咖啡廳、商圈／夜市與文化體驗，讓每一天的主題區域都不同且不重複。\n"
        "- 若 user_must_visit_places 有項目，**必須優先將這些手動選擇的景點／美食融入最順路的天數與時段**（若指定了 pinned_day / pinned_slot 請嚴格遵守），再由你補足整趟旅程其餘所有時段；若清單為空，則由你全權規劃最經典順暢的完整行程。\n"
        "- **每一天的早上、午餐、下午、晚餐／夜間都必須有具體店名或景點名稱**，不可留白或只寫「自由探索」。\n"
        "- 每日 `transit_guide` 請寫出具體交通工具、地鐵／鐵路線名或車程估計（依小資／標準／豪華版本調整大眾運輸或計程車／包車建議）。\n"
        "- 每日 `tips` 請提供 2～3 條實用注意點（例如排隊避開時段、預約方式、公休日或動線提醒）。\n"
        "- 每日 `places` 請列出 4～5 個當天重點景點與美食（含原文店名 `local_name`、地址、電話、Google Maps 與資訊連結）。\n"
        "- 全程使用繁體中文（台灣常用術語），僅輸出合法 JSON，不得包含 Markdown 圍欄或額外說明。\n"
        f"{concise_rule}"
        "- 若不確定某店家的確切電話，請填寫「請於地圖連結查詢最新電話」，不可編造假電話。\n"
        "- map_url 請提供有效的 https://www.google.com/maps/search/?api=1&query=... 連結。\n"
        "- info_url 請提供官方網站或 Google 搜尋連結（須以 https:// 開頭）。\n"
        "JSON 結構必須嚴格符合：\n"
        "{\n"
        '  "summary_table": [{"day": "Day 1", "date": "2027-04-10（週六）", "city": "首爾", "morning": "...", "lunch": "...", "afternoon": "...", "dinner_night": "...", "transport_focus": "..."}],\n'
        '  "daily_guides": [{"day": 1, "date": "...", "city": "...", "title": "Day 1・主題區域名稱", "narrative": "120-200字詳細行程文字安排...", "transit_guide": "具體地鐵線路／車程／計程車建議...", "tips": ["注意點1", "注意點2", "注意點3"], "places": [{"name": "...", "local_name": "...", "category": "attraction|food|cafe|shopping", "address": "...", "phone": "...", "map_url": "https://...", "info_url": "https://...", "note": "..."}]}],\n'
        '  "general_notes": ["整體行前與交通注意點1", "注意點2", "注意點3"]\n'
        "}\n\n"
        f"旅程規劃條件：\n{json.dumps(compact_input, ensure_ascii=False)}"
    )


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


def generate_studio_narrative(
    payload: dict[str, Any],
    genai_client: Any | None = None,
    model_name: str | None = None,
) -> dict[str, Any]:
    """優先直接共用 Travel Planner 既有的 genai.Client 與低階模型設定；獨立執行時才退回環境變數 REST 呼叫或本機範本。"""
    _load_local_env()
    model = (
        (model_name or "").strip()
        or os.environ.get("GEMINI_ESTIMATE_MODEL", "").strip()
        or os.environ.get("GEMINI_MODEL", "").strip()
        or DEFAULT_GEMINI_MODEL
    )
    prompt = _build_gemini_prompt(payload)

    max_tokens = _get_max_output_tokens()
    grounding_on = _is_grounding_enabled()

    # 1. 直接共用 Travel Planner 已初始化的 genai.Client（使用官方 types.GenerateContentConfig + 模型備援鏈）
    if genai_client is not None:
        try:
            from google.genai import types as genai_types
        except Exception:
            genai_types = None

        candidate_models: list[str] = []
        for m in (model, *FALLBACK_GEMINI_MODELS):
            if m and m not in candidate_models:
                candidate_models.append(m)

        last_err_name = "UnknownError"
        for try_model in candidate_models:
            configs_to_try: list[tuple[bool, dict[str, Any]]] = []
            if grounding_on:
                configs_to_try.append((True, {"temperature": 0.4, "max_output_tokens": max_tokens, "response_mime_type": "application/json", "tools": [{"google_search": {}}]}))
            configs_to_try.append((False, {"temperature": 0.4, "max_output_tokens": max_tokens, "response_mime_type": "application/json"}))

            for use_grounding, cfg_dict in configs_to_try:
                try:
                    cfg_obj = genai_types.GenerateContentConfig(**cfg_dict) if genai_types is not None else cfg_dict
                    resp = genai_client.models.generate_content(
                        model=try_model,
                        contents=prompt,
                        config=cfg_obj,
                    )
                    parsed = _extract_json_object(getattr(resp, "text", "") or "")
                    if parsed and isinstance(parsed.get("daily_guides"), list) and len(parsed["daily_guides"]) > 0:
                        clean = _sanitize_gemini_output(parsed, str(payload.get("country") or "日本"))
                        return {
                            "source": "gemini_live",
                            "model": try_model,
                            "grounding_enabled": use_grounding,
                            "fallback_reason": None,
                            **clean,
                        }
                except Exception as exc:
                    last_err_name = type(exc).__name__
                    logger.warning("Gemini model=%s grounding=%s failed: %s", try_model, use_grounding, exc)
                    continue
        return _build_fallback_narrative(payload, model, f"fallback:{last_err_name}")

    # 2. 獨立沙盒模式備援：若未傳入 genai_client，嘗試讀取環境變數 GEMINI_API_KEY
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        return _build_fallback_narrative(payload, model, "尚未設定 GEMINI_API_KEY，目前以本機結構化範本呈現。")

    url = f"https://generativelanguage.googleapis.com/v1beta/models/{quote(model)}:generateContent?key={quote(api_key)}"
    req_body: dict[str, Any] = {
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.4,
            "maxOutputTokens": max_tokens,
            "responseMimeType": "application/json",
        },
    }
    if grounding_on:
        req_body["tools"] = [{"google_search": {}}]
    req = Request(
        url,
        data=json.dumps(req_body).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urlopen(req, timeout=25) as resp:
            raw = json.loads(resp.read().decode("utf-8"))
        candidates = raw.get("candidates") or []
        parts = (((candidates[0] if candidates else {}).get("content") or {}).get("parts")) or []
        text = "".join(str(p.get("text", "")) for p in parts if isinstance(p, dict)).strip()
        parsed = _extract_json_object(text)
        if not parsed or not isinstance(parsed.get("daily_guides"), list):
            return _build_fallback_narrative(payload, model, "Gemini 回傳格式不符預期，已自動切換為本機結構化範本。")
        clean = _sanitize_gemini_output(parsed, str(payload.get("country") or "日本"))
        return {
            "source": "gemini_live",
            "model": model,
            "fallback_reason": None,
            **clean,
        }
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
        return _build_fallback_narrative(payload, model, f"Gemini 連線降級（{type(exc).__name__}），已切換為本機結構化範本。")
