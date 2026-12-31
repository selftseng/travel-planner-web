from __future__ import annotations
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SlotName = Literal["morning", "lunch", "afternoon", "dinner", "night"]

def _validate_iso_weekdays(v: list[int]) -> list[int]:
    for d in v:
        if not isinstance(d, int) or isinstance(d, bool) or d < 1 or d > 7:
            raise ValueError("closed_weekdays must use ISO 8601 integers 1..7.")
    return v

class StopInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    stop_id: str = Field(min_length=1)
    city: str = Field(min_length=1)
    local_name: str | None = None
    role: Literal["entry", "stopover", "exit"] = "stopover"
    days: float = Field(gt=0.0, le=60.0)
    locked: bool = False
    order: int = Field(ge=0, le=50)

    @field_validator("days")
    @classmethod
    def check_half_day_step(cls, v: float) -> float:
        if abs(v * 2 - round(v * 2)) > 1e-6:
            raise ValueError("days must be a multiple of 0.5.")
        return v

class CandidatePlace(BaseModel):
    model_config = ConfigDict(extra="forbid")
    place_id: str = Field(min_length=1)
    city: str = Field(min_length=1)
    name: str = Field(min_length=1)
    local_name: str | None = None
    category: Literal["attraction", "food", "cafe", "shopping"] = "attraction"
    must_visit: bool = False
    is_custom: bool = False
    pinned_day: int | None = Field(default=None, ge=1)
    pinned_slot: SlotName | None = None
    pinned_time_note: str | None = Field(default=None, max_length=120)
    est_hours: float = Field(ge=0.0, le=24.0)
    queue_buffer_hours: float = Field(default=0.0, ge=0.0, le=6.0)
    slot_preferences: list[SlotName] = Field(default_factory=lambda: ["morning", "afternoon"])
    indoor: bool = True
    closed_weekdays: list[int] = Field(default_factory=list)
    time_window_hint: str | None = None
    luggage_friendly: bool = False
    fallback_place_id: str | None = None
    area_tag: str | None = None
    sources: list[str] = Field(default_factory=list)
    lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    lng: float | None = Field(default=None, ge=-180.0, le=180.0)

    @field_validator("closed_weekdays")
    @classmethod
    def check_weekdays(cls, v: list[int]) -> list[int]:
        return _validate_iso_weekdays(v)

    @model_validator(mode="after")
    def validate_pin_consistency(self) -> CandidatePlace:
        if self.pinned_slot is not None and self.pinned_day is None:
            raise ValueError("pinned_slot requires pinned_day to be set.")
        return self

class TierProfile(BaseModel):
    model_config = ConfigDict(extra="forbid")
    queue_buffer_multiplier: float = 1.0
    meal_duration_multiplier: float = 1.0
    prefer_no_reservation: bool = False
    allow_taxi_shortcut: bool = False
    allow_private_transfer: bool = False

class TierProfiles(BaseModel):
    model_config = ConfigDict(extra="forbid")
    budget: TierProfile = Field(default_factory=lambda: TierProfile(queue_buffer_multiplier=1.0, meal_duration_multiplier=0.9))
    standard: TierProfile = Field(default_factory=TierProfile)
    luxury: TierProfile = Field(default_factory=lambda: TierProfile(queue_buffer_multiplier=0.5, meal_duration_multiplier=1.35, allow_taxi_shortcut=True, allow_private_transfer=True))

class BoundaryBufferSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool = True
    mode: str = "auto"

class BoundaryBuffers(BaseModel):
    model_config = ConfigDict(extra="forbid")
    arrival_half_day: BoundaryBufferSpec = Field(default_factory=BoundaryBufferSpec)
    departure_half_day: BoundaryBufferSpec = Field(default_factory=BoundaryBufferSpec)

class StudioPlanRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal["1.1"] = "1.1"
    studio_id: str = Field(min_length=1)
    locale_profile: str = "JP"
    country: str = Field(default="日本", max_length=60)
    total_days: float = Field(gt=0.0, le=60.0)
    day_step: float = 0.5
    transport_mode: str = Field(default="TRANSIT", max_length=32)
    stops: list[StopInput] = Field(min_length=1, max_length=20)
    candidates: list[CandidatePlace] = Field(default_factory=list, max_length=120)
    budget_tiers: list[Literal["budget", "standard", "luxury"]] = Field(default_factory=lambda: ["budget", "standard", "luxury"])
    tier_profiles: TierProfiles = Field(default_factory=TierProfiles)
    boundary_buffers: BoundaryBuffers = Field(default_factory=BoundaryBuffers)

    @model_validator(mode="after")
    def check_unique_stop_ids(self) -> StudioPlanRequest:
        seen: set[str] = set()
        for s in self.stops:
            if s.stop_id in seen:
                raise ValueError(f"Duplicate stop_id: {s.stop_id}")
            seen.add(s.stop_id)
        return self

class ScheduleSlotItem(BaseModel):
    place_id: str
    name: str
    category: str
    duration_hours: float
    transit_to_next: str | None = None
    why_picked: str | None = None

class DaySlots(BaseModel):
    morning: list[ScheduleSlotItem] = Field(default_factory=list)
    lunch: list[ScheduleSlotItem] = Field(default_factory=list)
    afternoon: list[ScheduleSlotItem] = Field(default_factory=list)
    dinner: list[ScheduleSlotItem] = Field(default_factory=list)
    night: list[ScheduleSlotItem] = Field(default_factory=list)

class DayPlan(BaseModel):
    day: int
    date: str
    weekday: int
    city: str
    slots: DaySlots
    rain_fallback_ids: list[str] = Field(default_factory=list)

class BoundaryShellItems(BaseModel):
    city: str
    items: list[ScheduleSlotItem] = Field(default_factory=list)

class BoundaryShells(BaseModel):
    arrival_half_day: BoundaryShellItems
    departure_half_day: BoundaryShellItems

class TierPlan(BaseModel):
    label: str
    boundary_shells: BoundaryShells
    days: list[DayPlan]

class TierPlans(BaseModel):
    budget: TierPlan
    standard: TierPlan
    luxury: TierPlan

class LuggageSegment(BaseModel):
    from_city: str
    to_city: str
    day_index: int
    strategy: Literal["hotel_forward", "coin_locker_or_delivery"]
    luggage_buffer_hours: float
    note: str

class ScheduleConflict(BaseModel):
    code: str
    severity: Literal["info", "warning", "error"] = "warning"
    message: str | None = None
    place_id: str | None = None
    day: int | None = None
    weekday: int | None = None
    fallback_place_id: str | None = None
    why_picked: str | None = None
    drop_reason: str | None = None

class HealthSummary(BaseModel):
    score: int
    grade: Literal["A", "B", "C", "D"]
    rain_ready_coverage: float
    unverified_hours_count: int
    conflict_count: int

class StudioPlanResponse(BaseModel):
    schema_version: Literal["1.1"] = "1.1"
    studio_id: str
    health_summary: HealthSummary
    luggage_segments: list[LuggageSegment]
    plans: TierPlans
    conflicts: list[ScheduleConflict] = Field(default_factory=list)
