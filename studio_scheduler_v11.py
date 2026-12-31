from __future__ import annotations
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any
from studio_schemas_v11 import (
    BoundaryShellItems, BoundaryShells, CandidatePlace, DayPlan, DaySlots,
    HealthSummary, LuggageSegment, ScheduleConflict, ScheduleSlotItem,
    StopInput, StudioPlanRequest, StudioPlanResponse, TierPlan, TierPlans, TierProfile,
)

SLOT_ORDER = ("morning", "lunch", "afternoon", "dinner", "night")
TIER_LABELS = {"budget": "小資經濟版", "standard": "標準均衡版", "luxury": "豪華享受版"}

@dataclass(frozen=True)
class IntercityLegEstimate:
    from_city: str
    to_city: str
    day_index: int
    duration_hours: float
    arrival_deduction_hours: float
    luggage_buffer_hours: float
    strategy: str
    note: str

def _default_legs(ordered_stops: list[StopInput]) -> list[IntercityLegEstimate]:
    legs: list[IntercityLegEstimate] = []
    cumulative_days = 0.0
    for idx in range(len(ordered_stops) - 1):
        src, dst = ordered_stops[idx], ordered_stops[idx + 1]
        cumulative_days += src.days
        arrival_day = max(1, int(round(cumulative_days)) + 1)
        if src.city == dst.city:
            continue
        is_short_stop = src.days <= 0.5 or dst.days <= 0.5
        strategy = "hotel_forward" if is_short_stop else "coin_locker_or_delivery"
        note = "含短停/過境銜接，建議行李直送下一樞紐或寄放車站" if is_short_stop else "跨城移動日建議預留寄物櫃或行李配送緩衝"
        legs.append(IntercityLegEstimate(src.city, dst.city, arrival_day, 1.5, 1.0, 0.5, strategy, note))
    return legs

def _compute_effective_duration(place: CandidatePlace, profile: TierProfile) -> float:
    base = max(0.0, place.est_hours)
    if place.category in ("food", "cafe"):
        base = base * profile.meal_duration_multiplier
    queue = max(0.0, place.queue_buffer_hours) * profile.queue_buffer_multiplier
    return round(base + queue, 2)

def _pick_slot(place: CandidatePlace, used_slots: set[str], preferred: str | None = None) -> str:
    if preferred and preferred in SLOT_ORDER:
        return preferred
    for slot in place.slot_preferences:
        if slot not in used_slots:
            return slot
    for slot in SLOT_ORDER:
        if slot not in used_slots:
            return slot
    return place.slot_preferences[0] if place.slot_preferences else "afternoon"

def _build_day_dates(total_days: int, start_date: date | None = None) -> list[tuple[int, date, int]]:
    base = start_date or date(2027, 4, 10)
    return [(d_num, base + timedelta(days=d_num - 1), (base + timedelta(days=d_num - 1)).isoweekday()) for d_num in range(1, total_days + 1)]

def _expand_stops_to_days(ordered_stops: list[StopInput], total_days: int, legs: list[IntercityLegEstimate], start_date: date | None = None) -> list[dict[str, Any]]:
    deduction_by_day: dict[int, float] = defaultdict(float)
    for leg in legs:
        deduction_by_day[leg.day_index] += leg.arrival_deduction_hours
    day_slots: list[dict[str, Any]] = []
    dates = _build_day_dates(total_days, start_date=start_date)
    cursor = 0
    for stop in ordered_stops:
        span = max(1, int(round(stop.days))) if cursor + 1 <= total_days else 0
        for _ in range(span):
            if cursor >= total_days:
                break
            day_num, d, weekday = dates[cursor]
            day_slots.append({"day": day_num, "date": d.isoformat(), "weekday": weekday, "city": stop.city, "budget_hours": max(2.0, round(8.0 - deduction_by_day.get(day_num, 0.0), 2)), "used_hours": 0.0, "slots": {k: [] for k in SLOT_ORDER}, "rain_fallback_ids": []})
            cursor += 1
    last_city = ordered_stops[-1].city
    while cursor < total_days:
        day_num, d, weekday = dates[cursor]
        day_slots.append({"day": day_num, "date": d.isoformat(), "weekday": weekday, "city": last_city, "budget_hours": max(2.0, round(8.0 - deduction_by_day.get(day_num, 0.0), 2)), "used_hours": 0.0, "slots": {k: [] for k in SLOT_ORDER}, "rain_fallback_ids": []})
        cursor += 1
    return day_slots

def _transit_label(tier: str, profile: TierProfile) -> str:
    if tier == "luxury" and profile.allow_private_transfer:
        return "包車/專車銜接"
    if profile.allow_taxi_shortcut:
        return "視況搭配計程車"
    return "大眾運輸/步行"

def _place_pinned_candidates(tier: str, profile: TierProfile, candidates: list[CandidatePlace], day_rows: list[dict[str, Any]], conflicts: list[ScheduleConflict]) -> set[str]:
    pinned_ids: set[str] = set()
    rows_by_day = {r["day"]: r for r in day_rows}
    for c in candidates:
        pinned_day = getattr(c, "pinned_day", None)
        if pinned_day is None:
            continue
        pinned_ids.add(c.place_id)
        target_row = rows_by_day.get(pinned_day)
        if target_row is None:
            conflicts.append(ScheduleConflict(code="OVERTIME_CITY_BUDGET", severity="warning", place_id=c.place_id, fallback_place_id=c.fallback_place_id, drop_reason=f"手排指定 Day {pinned_day} 超出目前總天數範圍，未能排入 {c.name}"))
            continue
        duration = _compute_effective_duration(c, profile)
        if target_row["weekday"] in c.closed_weekdays:
            conflicts.append(ScheduleConflict(code="CONFLICT_CLOSED_DAY", severity="warning", place_id=c.place_id, day=target_row["day"], weekday=target_row["weekday"], fallback_place_id=c.fallback_place_id, why_picked="保留手排釘選位置，同時提示公休備援", drop_reason=f"手排項目當日星期 ({target_row['weekday']}) 命中 closed_weekdays"))
        if target_row["city"] != c.city:
            conflicts.append(ScheduleConflict(code="OVERTIME_CITY_BUDGET", severity="warning", place_id=c.place_id, day=target_row["day"], drop_reason=f"手排城市 ({c.city}) 與 Day {pinned_day} 城市 ({target_row['city']}) 不一致，仍保留釘選"))
        pinned_slot = getattr(c, "pinned_slot", None)
        pinned_note = getattr(c, "pinned_time_note", None)
        used_slots = {k for k, items in target_row["slots"].items() if items}
        slot_name = _pick_slot(c, used_slots, preferred=pinned_slot)
        display_name = f"{c.name}（{pinned_note}）" if pinned_note else c.name
        target_row["slots"][slot_name].append(ScheduleSlotItem(place_id=c.place_id, name=display_name, category=c.category, duration_hours=duration, transit_to_next=_transit_label(tier, profile), why_picked=f"{TIER_LABELS[tier]} 手排釘選（Day {pinned_day} / {slot_name}）"))
        target_row["used_hours"] = round(target_row["used_hours"] + duration, 2)
    return pinned_ids

def _build_tier_plan(tier: str, profile: TierProfile, ordered_stops: list[StopInput], candidates: list[CandidatePlace], legs: list[IntercityLegEstimate], total_days: int, req: StudioPlanRequest) -> tuple[TierPlan, list[ScheduleConflict], int]:
    conflicts: list[ScheduleConflict] = []
    unverified_hours = 0
    candidates_by_id = {c.place_id: c for c in candidates}
    candidates_by_city: dict[str, list[CandidatePlace]] = defaultdict(list)
    for c in candidates:
        candidates_by_city[c.city].append(c)
    day_rows = _expand_stops_to_days(ordered_stops, total_days, legs)
    for row in day_rows:
        row["rain_fallback_ids"] = [c.place_id for c in candidates_by_city.get(row["city"], []) if c.indoor and row["weekday"] not in c.closed_weekdays][:2]
    pinned_ids = _place_pinned_candidates(tier, profile, candidates, day_rows, conflicts)
    for c in candidates:
        if c.place_id in pinned_ids or not c.must_visit:
            continue
        if not c.time_window_hint:
            unverified_hours += 1
        matching_days = [r for r in day_rows if r["city"] == c.city]
        if not matching_days:
            continue
        duration = _compute_effective_duration(c, profile)
        is_custom = bool(getattr(c, "is_custom", False))
        placed = False
        for row in matching_days:
            if row["weekday"] in c.closed_weekdays:
                fb = candidates_by_id.get(c.fallback_place_id) if c.fallback_place_id else None
                conflicts.append(ScheduleConflict(code="CONFLICT_CLOSED_DAY", severity="warning", place_id=c.place_id, day=row["day"], weekday=row["weekday"], fallback_place_id=c.fallback_place_id, why_picked=f"改推同區備援 {fb.name}" if fb else "目標日逢公休，建議改期或替換", drop_reason=f"當日星期 ({row['weekday']}) 命中 closed_weekdays"))
                continue
            if row["used_hours"] + duration <= row["budget_hours"]:
                used_slots = {k for k, items in row["slots"].items() if items}
                slot_name = _pick_slot(c, used_slots)
                source_tag = "個人必去" if is_custom else TIER_LABELS[tier]
                remaining = round(row["budget_hours"] - row["used_hours"] - duration, 2)
                row["slots"][slot_name].append(ScheduleSlotItem(place_id=c.place_id, name=c.name, category=c.category, duration_hours=duration, transit_to_next=_transit_label(tier, profile), why_picked=f"{source_tag} 排程命中（剩餘預算 {remaining}h）"))
                row["used_hours"] = round(row["used_hours"] + duration, 2)
                placed = True
                break
        if not placed:
            conflicts.append(ScheduleConflict(code="OVERTIME_CITY_BUDGET", severity="warning", place_id=c.place_id, fallback_place_id=c.fallback_place_id, drop_reason=f"{c.city} 可用時段已滿，未能排入 {c.name}"))
    day_plans = [DayPlan(day=r["day"], date=r["date"], weekday=r["weekday"], city=r["city"], slots=DaySlots(**r["slots"]), rain_fallback_ids=r["rain_fallback_ids"]) for r in day_rows]
    shells = BoundaryShells(arrival_half_day=BoundaryShellItems(city=ordered_stops[0].city, items=[]), departure_half_day=BoundaryShellItems(city=ordered_stops[-1].city, items=[]))
    return TierPlan(label=TIER_LABELS[tier], boundary_shells=shells, days=day_plans), conflicts, unverified_hours

def generate_studio_plan(req: StudioPlanRequest) -> StudioPlanResponse:
    ordered_stops = sorted(req.stops, key=lambda s: s.order)
    legs = _default_legs(ordered_stops)
    total_days_int = max(1, int(round(req.total_days)))
    luggage_segments = [LuggageSegment(from_city=l.from_city, to_city=l.to_city, day_index=l.day_index, strategy=l.strategy, luggage_buffer_hours=l.luggage_buffer_hours, note=l.note) for l in legs]
    all_conflicts: list[ScheduleConflict] = []
    allocated_sum = round(sum(s.days for s in ordered_stops) * 2) / 2
    if abs(allocated_sum - req.total_days) > 1e-6:
        all_conflicts.append(ScheduleConflict(code="UNBALANCED_TOTAL_DAYS", severity="warning", message=f"城市天數總和 ({allocated_sum}) 與旅遊總天數 ({req.total_days}) 不一致。"))
    tier_map = {"budget": req.tier_profiles.budget, "standard": req.tier_profiles.standard, "luxury": req.tier_profiles.luxury}
    built_tiers: dict[str, TierPlan] = {}
    total_unverified = 0
    for tier_name, profile in tier_map.items():
        tier_plan, tier_conflicts, unverified = _build_tier_plan(tier_name, profile, ordered_stops, req.candidates, legs, total_days_int, req)
        built_tiers[tier_name] = tier_plan
        total_unverified += unverified
        if tier_name == "standard":
            all_conflicts.extend(tier_conflicts)
    indoor_count = sum(1 for c in req.candidates if c.indoor)
    rain_coverage = round(indoor_count / len(req.candidates), 2) if req.candidates else 0.0
    conflict_count = len(all_conflicts)
    score = max(30, min(100, 95 - conflict_count * 10 - (total_unverified // 3) * 2))
    grade = "A" if score >= 90 else ("B" if score >= 75 else ("C" if score >= 60 else "D"))
    return StudioPlanResponse(schema_version="1.1", studio_id=req.studio_id, health_summary=HealthSummary(score=score, grade=grade, rain_ready_coverage=rain_coverage, unverified_hours_count=total_unverified, conflict_count=conflict_count), luggage_segments=luggage_segments, plans=TierPlans(budget=built_tiers["budget"], standard=built_tiers["standard"], luxury=built_tiers["luxury"]), conflicts=all_conflicts)
