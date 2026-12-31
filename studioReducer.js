const VALID_SLOTS = new Set(["morning", "lunch", "afternoon", "dinner", "night"]);
const VALID_CATEGORIES = new Set(["attraction", "food", "cafe", "shopping"]);
const roundHalf = (v) => Math.round(Number(v) * 2) / 2;
const clampNonNegative = (v, fb = 0) => (Number.isFinite(Number(v)) && Number(v) >= 0 ? Math.round(Number(v) * 100) / 100 : fb);
const normalizeIsoWeekdays = (w) => Array.isArray(w) ? [...new Set(w.map(Number).filter((n) => Number.isInteger(n) && n >= 1 && n <= 7))].sort((a, b) => a - b) : [];
const upsertWarning = (ws, nw) => [...(ws || []).filter((w) => !(w.code === nw.code && w.targetId === nw.targetId)), nw];
const clearWarning = (ws, code, id) => (ws || []).filter((w) => !(w.code === code && w.targetId === id));
const makeCustomPlaceId = () => `custom_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;

export function studioReducer(state, action) {
switch (action.type) {
case "ADD_CUSTOM_PLACE": {
  const p = action.payload || {};
  const name = String(p.name || "").trim();
  const city = String(p.city || state.activeCity || "").trim();
  if (!name || !city) {
    return { ...state, warnings: upsertWarning(state.warnings, { code: "VALIDATION_ERROR", severity: "warning", scope: "candidate", targetId: "__new_custom__", message: "請填寫完整的城市與景點名稱。" }) };
  }
  const prefs = Array.isArray(p.slot_preferences) ? p.slot_preferences.filter((s) => VALID_SLOTS.has(s)) : [];
  const item = {
    place_id: p.place_id || makeCustomPlaceId(), city, name, local_name: p.local_name ? String(p.local_name).trim() : null,
    category: VALID_CATEGORIES.has(p.category) ? p.category : "attraction", must_visit: p.must_visit !== false, is_custom: true,
    pinned_day: null, pinned_slot: null, pinned_time_note: null, est_hours: clampNonNegative(p.est_hours, 1.5),
    queue_buffer_hours: clampNonNegative(p.queue_buffer_hours, 0.0), slot_preferences: prefs.length ? prefs : ["morning", "afternoon"],
    indoor: Boolean(p.indoor ?? true), closed_weekdays: normalizeIsoWeekdays(p.closed_weekdays),
    time_window_hint: p.time_window_hint ? String(p.time_window_hint).trim() : null, luggage_friendly: Boolean(p.luggage_friendly ?? false),
    fallback_place_id: p.fallback_place_id || null, area_tag: p.area_tag ? String(p.area_tag).trim() : "自訂區域", sources: ["manual"], lat: null, lng: null,
  };
  return { ...state, candidates: [...(state.candidates || []), item], warnings: clearWarning(state.warnings, "VALIDATION_ERROR", "__new_custom__"), planIsStale: true };
}
case "PIN_CANDIDATE_SLOT": {
  const { placeId, pinnedDay, pinnedSlot, pinnedTimeNote } = action.payload || {};
  const candidates = state.candidates || [];
  const idx = candidates.findIndex((c) => c.place_id === placeId);
  if (idx === -1) return state;
  const isEmptyDay = pinnedDay === null || pinnedDay === undefined || String(pinnedDay).trim() === "";
  const isEmptySlot = pinnedSlot === null || pinnedSlot === undefined || String(pinnedSlot).trim() === "";
  const normalizedDay = isEmptyDay ? null : Math.max(1, Math.trunc(Number(pinnedDay)));
  const normalizedSlot = pinnedSlot && VALID_SLOTS.has(pinnedSlot) ? pinnedSlot : null;
  if (pinnedDay === "" || (isEmptyDay && isEmptySlot)) {
    const nextCandidates = candidates.map((c, i) => i === idx ? { ...c, pinned_day: null, pinned_slot: null, pinned_time_note: null } : c);
    const warnings = clearWarning(clearWarning(clearWarning(state.warnings, "PIN_VALIDATION_ERROR", placeId), "PIN_OUT_OF_RANGE", placeId), "PIN_SLOT_COLLISION", placeId);
    return { ...state, candidates: nextCandidates, warnings, planIsStale: true };
  }
  if (normalizedDay === null && normalizedSlot !== null) {
    return { ...state, warnings: upsertWarning(state.warnings, { code: "PIN_VALIDATION_ERROR", severity: "warning", scope: "candidate", targetId: placeId, message: "指定手排時段前，請先選擇指定天數（pinned_day）。" }) };
  }
  const nextNote = pinnedTimeNote !== undefined ? (String(pinnedTimeNote).trim() || null) : (candidates[idx].pinned_time_note ?? null);
  const nextCandidates = candidates.map((c, i) => i === idx ? { ...c, must_visit: true, pinned_day: normalizedDay, pinned_slot: normalizedSlot, pinned_time_note: nextNote } : c);
  let warnings = clearWarning(clearWarning(clearWarning(state.warnings, "PIN_VALIDATION_ERROR", placeId), "PIN_OUT_OF_RANGE", placeId), "PIN_SLOT_COLLISION", placeId);
  const maxDay = Math.max(1, Math.ceil(roundHalf(state.totalDays || 1)));
  if (normalizedDay > maxDay) {
    warnings = upsertWarning(warnings, { code: "PIN_OUT_OF_RANGE", severity: "warning", scope: "candidate", targetId: placeId, message: "手排指定天數超出目前旅遊總天數範圍。" });
  }
  if (normalizedSlot !== null && nextCandidates.some((c, i) => i !== idx && c.pinned_day === normalizedDay && c.pinned_slot === normalizedSlot)) {
    warnings = upsertWarning(warnings, { code: "PIN_SLOT_COLLISION", severity: "info", scope: "candidate", targetId: placeId, message: "同日同時段已有多個手排項目，建議微調避免過擠。" });
  }
  return { ...state, candidates: nextCandidates, warnings, planIsStale: true };
}
default: return state;
}
}
