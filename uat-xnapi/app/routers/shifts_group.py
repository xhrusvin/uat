import logging
from datetime import datetime, timezone
from typing import Optional

from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel
from slowapi import Limiter
from slowapi.util import get_remote_address

from app.core.config import settings
from app.core.security import verify_api_key

logger = logging.getLogger(__name__)
limiter = Limiter(key_func=get_remote_address)
router = APIRouter(prefix="/shifts-group", tags=["Shifts Group"])


def _get_db():
    from app.db.database import _client
    return _client[settings.MONGODB_DB]


def _serialize(doc: dict) -> dict:
    result = {}
    for k, v in doc.items():
        key = "id" if k == "_id" else k
        if isinstance(v, ObjectId):
            result[key] = str(v)
        elif hasattr(v, "isoformat"):
            result[key] = v.isoformat()
        elif isinstance(v, list):
            result[key] = [str(i) if isinstance(i, ObjectId) else i for i in v]
        else:
            result[key] = v
    return result


# ── Schemas ───────────────────────────────────────────────────────────────────

class ShiftGroupCreate(BaseModel):
    name:        Optional[str] = None
    shift_ids:   list          = []   # list of shifts._id strings

MAX_SHIFTS_PER_REQUEST = 8

class AddShiftsRequest(BaseModel):
    group_id:   Optional[str] = None  # if omitted, a new group is created
    group_name: Optional[str] = None  # name for new group (optional)
    shift_ids:  list   # list of shifts._id strings to add


class RemoveShiftsRequest(BaseModel):
    group_id:  str
    shift_ids: list   # list of shifts._id strings to remove


# ── CREATE group ──────────────────────────────────────────────────────────────

@router.post(
    "/",
    summary="Create a shift group",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def create_shift_group(request: Request, payload: ShiftGroupCreate):
    """
    Body: { "name": "Optional name", "shift_ids": ["<shift_id>", ...] }
    Creates a shifts_group document and validates all shift_ids exist.
    """
    db = _get_db()
    now = datetime.now(timezone.utc)

    # Validate and resolve shift ObjectIds
    shift_oids = []
    invalid = []
    for sid in payload.shift_ids:
        if ObjectId.is_valid(str(sid)):
            shift_oids.append(ObjectId(str(sid)))
        else:
            invalid.append(sid)

    if invalid:
        raise HTTPException(status_code=422, detail=f"Invalid shift_ids: {invalid}")

    # Verify shifts exist
    if shift_oids:
        found = await db["shifts"].count_documents({"_id": {"$in": shift_oids}})
        if found != len(shift_oids):
            raise HTTPException(status_code=404, detail="One or more shifts not found")

    doc = {
        "name":       payload.name or None,
        "shift_ids":  shift_oids,
        "created_at": now,
        "updated_at": now,
    }
    result = await db["shifts_group"].insert_one(doc)
    doc["_id"] = result.inserted_id

    logger.info(f"shifts_group created: {result.inserted_id} shifts={len(shift_oids)}")
    return {"success": True, "data": _serialize(doc)}


# ── GET group ─────────────────────────────────────────────────────────────────

class ShiftGroupDetailRequest(BaseModel):
    group_id:          str
    qqi_status_number: Optional[int] = None  # filter by users.qqi_status_number


@router.post(
    "/detail",
    summary="Get a shift group with shift details",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def get_shift_group(request: Request, payload: ShiftGroupDetailRequest):
    db = _get_db()
    if not ObjectId.is_valid(payload.group_id):
        raise HTTPException(status_code=422, detail="Invalid group_id")

    group_oid = ObjectId(payload.group_id)
    group = await db["shifts_group"].find_one({"_id": group_oid})
    if not group:
        raise HTTPException(status_code=404, detail="Shift group not found")

    # Enrich with shift details
    shift_oids = group.get("shift_ids") or []
    shifts = []

    # Pool counts for the group
    pool_selected_count = await db["shifts_group_pool"].count_documents({"group_id": group_oid, "selected": 1})

    # Upstream client for available-staff-list
    import httpx as _httpx_g
    from app.core.config import settings as _settings_g
    _upstream_url_g = f"{_settings_g.SHIFT_URL.rstrip('/')}/ai/shifts/available-staff-list"
    _upstream_headers_g = {
        "Api-Key":      _settings_g.SHIFT_INTERNAL_API_KEY,
        "Content-Type": "application/json",
        "Accept":       "application/json",
    }

    if shift_oids:
        async with _httpx_g.AsyncClient(timeout=30.0) as _hc:
            async for sh in db["shifts"].find(
                {"_id": {"$in": shift_oids}},
                {"name": 1, "shift_code": 1, "shift_id": 1, "date": 1, "start_time": 1,
                 "end_time": 1, "location": 1, "client_name": 1, "user_type": 1, "shift_timing": 1}
            ):
                sh_id  = sh["_id"]
                xn_id  = sh.get("shift_id")

                # Get available staff count from upstream
                available_from_bulk = 0
                if xn_id:
                    try:
                        _resp = await _hc.post(
                            _upstream_url_g,
                            json={"shift_id": xn_id},
                            headers=_upstream_headers_g
                        )
                        if _resp.status_code == 200:
                            _data = _resp.json().get("data") or []
                            available_from_bulk = len([
                                s for s in _data
                                if not s.get("is_excluded") and s.get("excluded") != 1
                            ])
                    except Exception:
                        pass

                shifts.append({
                    "id":                  str(sh_id),
                    "name":                sh.get("name") or sh.get("shift_code"),
                    "shift_code":          sh.get("shift_code"),
                    "date":                sh["date"].isoformat() if sh.get("date") and hasattr(sh["date"], "isoformat") else str(sh.get("date", "")),
                    "start_time":          sh.get("start_time"),
                    "end_time":            sh.get("end_time"),
                    "location":            sh.get("location") or sh.get("client_name") or "",
                    "user_type":           sh.get("user_type"),
                    "shift_timing":        sh.get("shift_timing"),
                    "staff_in_pool":       pool_selected_count,
                    "from_bulk": available_from_bulk,
                })

    s = _serialize(group)
    s["shifts"] = shifts
    s["shift_count"] = len(shifts)

    # Fetch pool users from shifts_group_pool
    pool_docs = await db["shifts_group_pool"].find({"group_id": group_oid}).to_list(5000)
    pool_user_oids = [
        p["user_id"] for p in pool_docs
        if p.get("user_id") and ObjectId.is_valid(str(p.get("user_id", "")))
    ]
    pool_user_map: dict = {}
    if pool_user_oids:
        async for u in db["users"].find(
            {"_id": {"$in": pool_user_oids}},
            {"first_name": 1, "last_name": 1, "email": 1, "phone": 1,
             "xn_user_id": 1, "designation": 1, "rating": 1, "status": 1}
        ):
            pool_user_map[str(u["_id"])] = u

    pool_users = []
    for p in pool_docs:
        uid_str = str(p.get("user_id", ""))
        u = pool_user_map.get(uid_str, {})
        pool_users.append({
            "id":          str(p["_id"]),
            "user_id":     uid_str,
            "xn_user_id":  u.get("xn_user_id"),
            "name":        " ".join(filter(None, [u.get("first_name",""), u.get("last_name","")])).strip() or "—",
            "email":       u.get("email"),
            "phone":       u.get("phone"),
            "designation": u.get("designation"),
            "rating":      u.get("rating"),
            "status":      u.get("status"),
            "added_at":    p["added_at"].isoformat() if p.get("added_at") and hasattr(p["added_at"], "isoformat") else None,
            "added_by":    p.get("added_by"),
        })

    s["pool_users"]  = pool_users
    s["pool_count"]  = len(pool_users)

    # Channel counts from shifts_group_users
    channel_counts = {"Phone": 0, "WhatsApp": 0, "Email": 0, "SMS": 0, "total": 0}
    async for su in db["shifts_group_users"].find(
        {"group_id": group_oid},
        {"channel": 1}
    ):
        ch = su.get("channel") or "Phone"
        if ch in channel_counts:
            channel_counts[ch] += 1
        else:
            channel_counts[ch] = 1
        channel_counts["total"] += 1

    # Channel counts from pool (selected=1)
    pool_channel_counts = {"Phone": 0, "WhatsApp": 0, "Email": 0, "SMS": 0, "total": 0}
    for p in pool_docs:
        if p.get("selected") == 1:
            ch = p.get("channel") or "Phone"
            if ch in pool_channel_counts:
                pool_channel_counts[ch] += 1
            else:
                pool_channel_counts[ch] = 1
            pool_channel_counts["total"] += 1

    s["channel_counts"]      = channel_counts
    s["pool_channel_counts"] = pool_channel_counts
    avail_su = await db["shifts_group_users"].find(
        {"group_id": group_oid, "availability": 1},
        {"user_id": 1, "availability": 1, "call_processed_at": 1,
         "outreach_id": 1, "conversation_id": 1, "shift_id": 1}
    ).to_list(length=500)

    avail_user_oids = [
        ObjectId(str(su["user_id"])) for su in avail_su
        if su.get("user_id") and ObjectId.is_valid(str(su.get("user_id", "")))
    ]
    avail_user_map: dict = {}
    if avail_user_oids:
        async for u in db["users"].find(
            {"_id": {"$in": avail_user_oids}},
            {"first_name": 1, "last_name": 1, "email": 1, "phone": 1,
             "xn_user_id": 1, "designation": 1, "rating": 1,
             "county": 1, "county_id": 1, "tags": 1, "location": 1,
             "visa_hours_used": 1, "visa_hours_total": 1}
        ):
            avail_user_map[str(u["_id"])] = u

    AVAIL_TEXT = {1: "Available", 0: "Not Available", 3: "Voicemail", 4: "Call Not Attended", 6: "Call Not Triggered"}

    from app.routers.staff import _haversine_km as _hav_sg, _user_coords as _uc_sg

    available_staff = []
    for su in avail_su:
        uid_str   = str(su.get("user_id", ""))
        u         = avail_user_map.get(uid_str, {})
        avail_val = su.get("availability")
        raw_oid   = su.get("outreach_id")
        user_oid_val = su.get("user_id")

        # Staff tags
        raw_tags   = u.get("tags") or []
        staff_tags = [
            {"id": str(t.get("id","")), "name": t.get("name","")} if isinstance(t, dict)
            else {"id": "", "name": str(t)} for t in raw_tags
        ]

        # Last contacted
        last_contacted = None
        lc_su = await db["shifts_group_users"].find_one(
            {"user_id": user_oid_val, "call_processed_at": {"$ne": None}},
            sort=[("call_processed_at", -1)], projection={"call_processed_at": 1}
        )
        if lc_su and lc_su.get("call_processed_at"):
            from datetime import timezone as _tz_sg
            lc = lc_su["call_processed_at"]
            if hasattr(lc, "tzinfo") and lc.tzinfo is None:
                lc = lc.replace(tzinfo=_tz_sg.utc)
            diff = int((datetime.now(_tz_sg.utc) - lc).total_seconds())
            if diff < 60:       last_contacted = "just now"
            elif diff < 3600:   last_contacted = f"{diff//60} minute{'s' if diff//60!=1 else ''} ago"
            elif diff < 86400:  last_contacted = f"{diff//3600} hour{'s' if diff//3600!=1 else ''} ago"
            else:               last_contacted = f"{diff//86400} day{'s' if diff//86400!=1 else ''} ago"

        # Distance (no single client coord for group — skip)
        distance_km = None

        # Response + call_details
        response_text = response_time_sg = None
        call_details  = None
        conv_sg = await db["shift_booking_conv"].find_one(
            {"user_id": uid_str},
            {"turns": 1, "started_at": 1, "ended_at": 1,
             "elevenlabs_conversation_id": 1, "round_number": 1,
             "phone": 1, "duration_seconds": 1, "confidence": 1}
        )
        if conv_sg:
            for turn in reversed(conv_sg.get("turns") or []):
                if turn.get("role") in ("user", "human") and turn.get("message"):
                    response_text = turn["message"]
                    ts = turn.get("ts")
                    if ts and hasattr(ts, "strftime"):
                        response_time_sg = ts.strftime("%H:%M")
                    break
            started_sg = conv_sg.get("started_at")
            ended_sg   = conv_sg.get("ended_at")
            dur_sg     = conv_sg.get("duration_seconds")
            if not dur_sg and started_sg and ended_sg:
                dur_sg = int((ended_sg - started_sg).total_seconds())
            pt_sg      = started_sg.strftime("%H:%M:%S") if started_sg and hasattr(started_sg, "strftime") else None
            rn_sg      = conv_sg.get("round_number", 1)
            ph_sg      = conv_sg.get("phone") or u.get("phone")
            ai_sg      = None
            conf_sg    = conv_sg.get("confidence")
            for turn in reversed(conv_sg.get("turns") or []):
                if turn.get("role") in ("user", "human") and turn.get("message"):
                    t_ts = turn.get("ts")
                    t_t  = t_ts.strftime("%H:%M") if t_ts and hasattr(t_ts, "strftime") else None
                    cp   = f"{int(conf_sg * 100)}% confidence" if conf_sg else None
                    parts = [f'"{turn["message"]}"']
                    if t_t: parts.append(f"at {t_t}")
                    if cp:  parts.append(f"· {cp}")
                    ai_sg = " ".join(parts)
                    break
            call_details = {
                "called_via": f"{ph_sg} (phone)" if ph_sg else "Phone",
                "placed_at":  f"{pt_sg} · Round {rn_sg}" if pt_sg else None,
                "duration":   f"{dur_sg} seconds" if dur_sg else None,
                "ai_heard":   ai_sg,
            }

        available_staff.append({
            "id":                  uid_str,
            "xn_user_id":          u.get("xn_user_id"),
            "name":                " ".join(filter(None, [u.get("first_name",""), u.get("last_name","")])).strip() or "—",
            "email":               u.get("email"),
            "phone":               u.get("phone"),
            "designation":         u.get("designation"),
            "rating":              u.get("rating"),
            "county":              u.get("county"),
            "county_id":           str(u["county_id"]) if u.get("county_id") else None,
            "prior_shifts_here":   0,
            "last_contacted":      last_contacted,
            "staff_tags":          staff_tags,
            "visa_hours_remaining": "8/24",
            "channel":             "Phone",
            "response_text":       response_text,
            "response_time":       response_time_sg,
            "availability":        avail_val,
            "availability_text":   AVAIL_TEXT.get(avail_val, "Unknown"),
            "group_id":            str(group_oid),
            "outreach_id":         str(raw_oid) if raw_oid else None,
            "conversation_id":     su.get("conversation_id"),
            "distance_km":         distance_km,
            "call_details":        call_details,
            "confirm": {
                "staff_label":   f"{' '.join(filter(None, [u.get('first_name',''), u.get('last_name','')])).strip()} · ★ {u.get('rating') or '—'} · 0 prior shifts here",
                "prior_shifts_here": 0,
                "rating":        u.get("rating"),
                "shift":         None,
                "placed_at":     None,
                "confirmed_by":  None,
            },
        })

    s["available_staff"] = available_staff
    s["available_count"] = len(available_staff)

    return {"success": True, "data": s}


# ── LIST groups ───────────────────────────────────────────────────────────────

@router.get(
    "/",
    summary="List all shift groups",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def list_shift_groups(request: Request):
    db = _get_db()
    docs = await db["shifts_group"].find({}).sort("created_at", -1).to_list(200)
    data = []
    for d in docs:
        s = _serialize(d)
        s["shift_count"] = len(d.get("shift_ids") or [])
        data.append(s)
    return {"success": True, "total": len(data), "data": data}


# ── ADD shifts to group ───────────────────────────────────────────────────────

@router.post(
    "/add-shifts",
    summary="Add shifts to an existing group",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def add_shifts_to_group(request: Request, payload: AddShiftsRequest):
    """
    Body: { "group_id"?: "...", "group_name"?: "...", "shift_ids": [...] }
    If group_id is missing → creates a new group.
    If group_id is provided → adds shifts to existing group (skips duplicates).
    """
    db  = _get_db()
    now = datetime.now(timezone.utc)

    # Validate shift_ids
    shift_oids = []
    invalid = []
    for sid in payload.shift_ids:
        if ObjectId.is_valid(str(sid)):
            shift_oids.append(ObjectId(str(sid)))
        else:
            invalid.append(sid)
    if invalid:
        raise HTTPException(status_code=422, detail=f"Invalid shift_ids: {invalid}")
    if not shift_oids:
        raise HTTPException(status_code=400, detail="No valid shift_ids provided")

    if len(shift_oids) > MAX_SHIFTS_PER_REQUEST:
        raise HTTPException(
            status_code=400,
            detail=f"Maximum {MAX_SHIFTS_PER_REQUEST} shifts allowed at a time. "
                   f"You sent {len(shift_oids)}.",
        )

    # ── Create new group if group_id not provided ─────────────────────────────
    if not payload.group_id:
        doc = {
            "name":       payload.group_name or None,
            "shift_ids":  shift_oids,
            "created_at": now,
            "updated_at": now,
        }
        result = await db["shifts_group"].insert_one(doc)
        return {
            "success":     True,
            "action":      "created",
            "message":     f"New group created with {len(shift_oids)} shift(s)",
            "group_id":    str(result.inserted_id),
            "group_name":  payload.group_name or None,
            "shift_count": len(shift_oids),
        }

    # ── Add to existing group ─────────────────────────────────────────────────
    if not ObjectId.is_valid(payload.group_id):
        raise HTTPException(status_code=422, detail="Invalid group_id")

    group = await db["shifts_group"].find_one({"_id": ObjectId(payload.group_id)})
    if not group:
        raise HTTPException(status_code=404, detail="Shift group not found")

    await db["shifts_group"].update_one(
        {"_id": ObjectId(payload.group_id)},
        {
            "$addToSet": {"shift_ids": {"$each": shift_oids}},
            "$set":      {"updated_at": now},
        }
    )

    updated = await db["shifts_group"].find_one({"_id": ObjectId(payload.group_id)})
    return {
        "success":     True,
        "action":      "updated",
        "message":     f"{len(shift_oids)} shift(s) added to group",
        "group_id":    payload.group_id,
        "group_name":  updated.get("name"),
        "shift_count": len(updated.get("shift_ids") or []),
    }


# ── REMOVE shifts from group ──────────────────────────────────────────────────

@router.post(
    "/remove-shifts",
    summary="Remove shifts from a group",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def remove_shifts_from_group(request: Request, payload: RemoveShiftsRequest):
    """
    Body: { "group_id": "...", "shift_ids": ["<shift_id>", ...] }
    """
    db = _get_db()
    if not ObjectId.is_valid(payload.group_id):
        raise HTTPException(status_code=422, detail="Invalid group_id")

    group = await db["shifts_group"].find_one({"_id": ObjectId(payload.group_id)})
    if not group:
        raise HTTPException(status_code=404, detail="Shift group not found")

    shift_oids = [ObjectId(str(sid)) for sid in payload.shift_ids if ObjectId.is_valid(str(sid))]
    if not shift_oids:
        raise HTTPException(status_code=400, detail="No valid shift_ids provided")

    now = datetime.now(timezone.utc)
    await db["shifts_group"].update_one(
        {"_id": ObjectId(payload.group_id)},
        {
            "$pull": {"shift_ids": {"$in": shift_oids}},
            "$set":  {"updated_at": now},
        }
    )

    updated = await db["shifts_group"].find_one({"_id": ObjectId(payload.group_id)})
    return {
        "success":     True,
        "message":     f"{len(shift_oids)} shift(s) removed from group",
        "group_id":    payload.group_id,
        "shift_count": len(updated.get("shift_ids") or []),
    }


# ── DELETE group ──────────────────────────────────────────────────────────────

class ShiftGroupDeleteRequest(BaseModel):
    group_id: str


@router.post(
    "/delete",
    summary="Delete a shift group",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def delete_shift_group(request: Request, payload: ShiftGroupDeleteRequest):
    db = _get_db()
    if not ObjectId.is_valid(payload.group_id):
        raise HTTPException(status_code=422, detail="Invalid group_id")

    result = await db["shifts_group"].delete_one({"_id": ObjectId(payload.group_id)})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail="Shift group not found")

    return {"success": True, "message": "Shift group deleted", "id": payload.group_id}


# ── shifts_group_pool ─────────────────────────────────────────────────────────

class GroupPoolAddRequest(BaseModel):
    group_id:  str
    user_ids:  list
    channel:   Optional[str] = None  # Email | SMS — not required when is_update == 1
    is_update: Optional[int] = 0     # 1 → replace pool: remove every user NOT in user_ids


class GroupPoolRemoveRequest(BaseModel):
    group_id: str
    user_id:  str   # single users._id


@router.post(
    "/pool/add",
    summary="Add staff to a shift group pool",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def add_staff_to_group_pool(request: Request, payload: GroupPoolAddRequest):
    """
    Body: {
        "group_id":  "...",
        "user_ids":  ["<user_id>", ...],
        "channel":   "Email" | "SMS",   # optional when is_update == 1
        "is_update": 0 | 1
    }

    is_update = 0 (default) → users are added to shifts_group_pool, existing
                              pool members are left in place. channel is
                              required and must be Email or SMS.
    is_update = 1           → the pool becomes exactly user_ids: every other
                              user is removed from shifts_group_pool for this
                              group, and the given user_ids are kept/added.
                              channel is optional here — when omitted, the
                              channel already stored in the pool is reused
                              (per row for existing members, and the group's
                              current channel for newly inserted ones).
    """
    db = _get_db()
    if not ObjectId.is_valid(payload.group_id):
        raise HTTPException(status_code=422, detail="Invalid group_id")

    group = await db["shifts_group"].find_one({"_id": ObjectId(payload.group_id)}, {"_id": 1})
    if not group:
        raise HTTPException(status_code=404, detail="Shift group not found")

    # Validate user ObjectIds
    user_oids = []
    invalid = []
    for uid in payload.user_ids:
        if ObjectId.is_valid(str(uid)):
            user_oids.append(ObjectId(str(uid)))
        else:
            invalid.append(uid)
    if invalid:
        raise HTTPException(status_code=422, detail=f"Invalid user_ids: {invalid}")
    if not user_oids:
        raise HTTPException(status_code=400, detail="No valid user_ids provided")

    now       = datetime.now(timezone.utc)
    group_oid = ObjectId(payload.group_id)
    is_update = 1 if payload.is_update == 1 else 0

    # ── Resolve channel ───────────────────────────────────────────────────────
    # is_update == 1 and no channel sent → reuse whatever the pool already uses.
    channel = payload.channel or None
    if channel:
        #if channel not in ("Phone", "WhatsApp", "Email", "SMS"):
        if channel not in ("Email"):
            raise HTTPException(
                status_code=422,
                #detail="Temporarily disabled",
                detail="Channel must be Email. WhatsApp, SMS, and Phone temporarily disabled",
            )
    elif is_update == 1:
        # Prefer the channel of a user that is staying in the pool, else any
        # channel stored for this group.
        _ch_doc = await db["shifts_group_pool"].find_one(
            {"group_id": group_oid, "user_id": {"$in": user_oids}, "channel": {"$ne": None}},
            {"channel": 1},
        ) or await db["shifts_group_pool"].find_one(
            {"group_id": group_oid, "channel": {"$ne": None}},
            {"channel": 1},
        )
        channel = (_ch_doc or {}).get("channel") or None
        logger.info(f"[pool/add] is_update=1 group={payload.group_id} reusing channel={channel}")
    else:
        raise HTTPException(
            status_code=422,
            #detail="Temporarily disabled",
            detail="Channel is required and must be Email. WhatsApp, SMS, and Phone temporarily disabled",
        )

    # ── is_update = 1 → drop every pool member that is not in user_ids ────────
    removed = 0
    if is_update == 1:
        del_res = await db["shifts_group_pool"].delete_many({
            "group_id": group_oid,
            "user_id":  {"$nin": user_oids},
        })
        removed = del_res.deleted_count
        logger.info(
            f"[pool/add] is_update=1 group={payload.group_id} "
            f"removed={removed} keeping={len(user_oids)}"
        )

    # Reset all existing pool users selected=0 first (like shift-users/bulk)
    await db["shifts_group_pool"].update_many(
        {"group_id": group_oid},
        {"$set": {"selected": 0}}
    )

    # Get already added user_ids
    existing = {
        str(p["user_id"])
        async for p in db["shifts_group_pool"].find(
            {"group_id": group_oid, "user_id": {"$in": user_oids}},
            {"user_id": 1}
        )
    }

    inserted = 0
    skipped  = 0
    for oid in user_oids:
        if str(oid) in existing:
            # selected=1; only touch channel when one was sent or resolved,
            # so an is_update with no channel leaves each row's channel as-is.
            set_fields = {"selected": 1, "updated_at": now}
            if channel:
                set_fields["channel"] = channel
            await db["shifts_group_pool"].update_one(
                {"group_id": group_oid, "user_id": oid},
                {"$set": set_fields}
            )
            skipped += 1
            continue
        await db["shifts_group_pool"].insert_one({
            "group_id":  group_oid,
            "user_id":   oid,
            "channel":   channel,
            "selected":  1,
            "added_at":  now,
            "added_by":  "manual",
        })
        inserted += 1

    pool_total = await db["shifts_group_pool"].count_documents({"group_id": group_oid})

    if is_update == 1:
        message = (
            f"Pool updated: {len(user_oids)} staff kept "
            f"({inserted} added, {skipped} retained), {removed} removed"
        )
    else:
        message = f"{inserted} staff added to group pool"

    return {
        "success":    True,
        "message":    message,
        "group_id":   payload.group_id,
        "is_update":  is_update,
        "channel":    channel,
        "inserted":   inserted,
        "skipped":    skipped,
        "removed":    removed,
        "pool_total": pool_total,
    }


@router.post(
    "/pool/remove",
    summary="Remove staff from a shift group pool",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def remove_staff_from_group_pool(request: Request, payload: GroupPoolRemoveRequest):
    """
    Body: { "group_id": "...", "user_id": "<user_id>" }
    Removes user from shifts_group_pool and shifts_group_users.
    """
    db = _get_db()
    if not ObjectId.is_valid(payload.group_id):
        raise HTTPException(status_code=422, detail="Invalid group_id")
    if not ObjectId.is_valid(str(payload.user_id)):
        raise HTTPException(status_code=422, detail="Invalid user_id")

    group_oid = ObjectId(payload.group_id)
    user_oid  = ObjectId(str(payload.user_id))

    pool_result = await db["shifts_group_pool"].delete_many({
        "group_id": group_oid,
        "user_id":  user_oid,
    })

    # Also remove from shifts_group_users
    su_result = await db["shifts_group_users"].delete_many({
        "group_id": group_oid,
        "user_id":  user_oid,
    })

    return {
        "success":                    True,
        "message":                    "Staff removed from group pool and users",
        "group_id":                   payload.group_id,
        "user_id":                    payload.user_id,
        "pool_removed":               pool_result.deleted_count,
        "shifts_group_users_removed": su_result.deleted_count,
    }


@router.post(
    "/pool/list",
    summary="List staff in a shift group pool",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def list_group_pool(request: Request, payload: ShiftGroupDetailRequest):
    """
    Body: { "group_id": "..." }
    Returns all users in the shifts_group_pool with same structure as /shift-users/list.
    """
    db = _get_db()
    if not ObjectId.is_valid(payload.group_id):
        raise HTTPException(status_code=422, detail="Invalid group_id")

    group_oid = ObjectId(payload.group_id)
    group = await db["shifts_group"].find_one({"_id": group_oid}, {"_id": 1, "name": 1, "shift_ids": 1})
    if not group:
        raise HTTPException(status_code=404, detail="Shift group not found")

    pool_docs = await db["shifts_group_pool"].find({"group_id": group_oid}).to_list(5000)

    # ── Fetch upstream available-staff for all shifts in group ─────────────────
    from app.core.config import settings as _settings
    import httpx as _httpx
    import logging as _logging
    _log = _logging.getLogger(__name__)
    upstream_xn_ids_pool: set = set()
    upstream_dist_pool: dict = {}
    shift_ids_group = group.get("shift_ids") or []

    if shift_ids_group:
        xn_shift_docs_p = await db["shifts"].find(
            {"_id": {"$in": shift_ids_group}}, {"shift_id": 1}
        ).to_list(length=100)
        try:
            _url = f"{_settings.SHIFT_URL.rstrip('/')}/ai/shifts/available-staff-list"
            _headers = {"Api-Key": _settings.SHIFT_INTERNAL_API_KEY, "Content-Type": "application/json", "Accept": "application/json"}
            async with _httpx.AsyncClient(timeout=30.0) as _client:
                for _sd in xn_shift_docs_p:
                    _xn_sid = _sd.get("shift_id")
                    if not _xn_sid:
                        continue
                    try:
                        _resp = await _client.post(_url, json={"shift_id": _xn_sid}, headers=_headers)
                        if _resp.status_code == 200:
                            for _s in (_resp.json().get("data") or []):
                                _xn_id = str(_s.get("id", ""))
                                if _xn_id:
                                    upstream_xn_ids_pool.add(_xn_id)
                                    if _xn_id not in upstream_dist_pool:
                                        upstream_dist_pool[_xn_id] = _s.get("staff_shift_distance")
                    except Exception:
                        continue
        except Exception as _e:
            _log.warning(f"[pool/list] upstream failed: {_e}")

    if upstream_xn_ids_pool:
        _pool_xn: dict = {}
        _pool_uoids = [p["user_id"] for p in pool_docs if p.get("user_id")]
        async for _u in db["users"].find({"_id": {"$in": _pool_uoids}}, {"xn_user_id": 1}):
            _pool_xn[str(_u["_id"])] = _u.get("xn_user_id", "")
        pool_docs = [p for p in pool_docs if _pool_xn.get(str(p.get("user_id", ""))) in upstream_xn_ids_pool]

    user_oids = [p["user_id"] for p in pool_docs if p.get("user_id") and ObjectId.is_valid(str(p.get("user_id", "")))]
    user_map: dict = {}
    if user_oids:
        user_query: dict = {"_id": {"$in": user_oids}}
        if payload.qqi_status_number is not None:
            user_query["qqi_status_number"] = payload.qqi_status_number
        async for u in db["users"].find(
            user_query,
            {"first_name": 1, "last_name": 1, "email": 1, "phone": 1,
             "xn_user_id": 1, "designation": 1, "rating": 1, "status": 1,
             "county": 1, "county_id": 1, "country_id": 1, "tags": 1,
             "location": 1, "latitude": 1, "longitude": 1,
             "visa_hours_used": 1, "visa_hours_total": 1, "user_type_id": 1,
             "work_permit_exemption": 1, "consumed_hours": 1}
        ):
            user_map[str(u["_id"])] = u

    # Last contacted map from shifts_group_users
    last_contacted_map: dict = {}
    if user_oids:
        async for su in db["shifts_group_users"].find(
            {"user_id": {"$in": user_oids}, "call_processed_at": {"$ne": None}},
            {"user_id": 1, "call_processed_at": 1}
        ).sort("call_processed_at", -1):
            uid = str(su.get("user_id", ""))
            if uid not in last_contacted_map:
                last_contacted_map[uid] = su.get("call_processed_at")

    # ── Fetch visa hours for up to 2 users missing consumed_hours ─────────────
    visa_info_map_g: dict = {}
    try:
        # Get xn_shift_id from first shift in group
        _xn_shift_id_g = None
        _sids = group.get("shift_ids") or []
        if _sids:
            _sd = await db["shifts"].find_one({"_id": {"$in": _sids}}, {"shift_id": 1})
            if _sd:
                _xn_shift_id_g = _sd.get("shift_id")

        if _xn_shift_id_g:
            _users_list_g = list(user_map.values())
            _missing_g = [u for u in _users_list_g if u.get("xn_user_id") and u.get("consumed_hours") is None][:2]
            if _missing_g:
                import httpx as _httpx_g, asyncio as _asyncio_g
                _visa_url_g = f"{settings.USER_API_URL.rstrip('/')}/ai/recruitments/visa-hours"
                _visa_h_g   = {"Api-Key": settings.USER_EXTERNAL_API_KEY, "Content-Type": "application/json"}

                async def _fetch_visa_g(client, u):
                    xn_uid = u.get("xn_user_id")
                    uid_str = str(u["_id"])
                    try:
                        _vr = await client.get(_visa_url_g, params={"shift_id": _xn_shift_id_g, "staff_id": xn_uid}, headers=_visa_h_g)
                        if _vr.status_code == 200:
                            _vd = _vr.json().get("data") or {}
                            _upd = {k: _vd[k] for k in ("work_permit_exemption", "consumed_hours") if k in _vd}
                            if _upd:
                                await db["users"].update_one({"_id": u["_id"]}, {"$set": _upd})
                                u.update(_upd)
                                visa_info_map_g[uid_str] = {"status": "fetched", "data": _vd}
                            else:
                                visa_info_map_g[uid_str] = {"status": "empty_response"}
                        else:
                            visa_info_map_g[uid_str] = {"status": f"http_{_vr.status_code}", "error": _vr.text[:150]}
                    except Exception as _e:
                        visa_info_map_g[uid_str] = {"status": "error", "error": str(_e)}

                async with _httpx_g.AsyncClient(timeout=10.0) as _vc_g:
                    await _asyncio_g.gather(*[_fetch_visa_g(_vc_g, u) for u in _missing_g])
    except Exception as _eg:
        pass

    def _time_ago(dt):
        if not dt: return None
        if hasattr(dt, "tzinfo") and dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        diff = int((datetime.now(timezone.utc) - dt).total_seconds())
        if diff < 60:       return "just now"
        elif diff < 3600:   return f"{diff//60} minute{'s' if diff//60!=1 else ''} ago"
        elif diff < 86400:  return f"{diff//3600} hour{'s' if diff//3600!=1 else ''} ago"
        else:               return f"{diff//86400} day{'s' if diff//86400!=1 else ''} ago"

    staff = []
    for p in pool_docs:
        uid_str = str(p.get("user_id", ""))
        u       = user_map.get(uid_str, {})

        raw_tags = u.get("tags") or []
        staff_tags = [
            {"id": str(t.get("id","")), "name": t.get("name","")} if isinstance(t, dict)
            else {"id": "", "name": str(t)} for t in raw_tags
        ]

        lc_dt = last_contacted_map.get(uid_str)
        last_contacted = _time_ago(lc_dt)

        visa_used  = u.get("visa_hours_used")
        visa_total = u.get("visa_hours_total")
        visa_hours_remaining = f"{visa_used}/{visa_total}" if visa_used is not None and visa_total else None

        # Prior shifts at clients of shifts in this group
        prior_shifts = 0
        last_at_client = None
        shift_ids_in_group = group.get("shift_ids") or []
        if shift_ids_in_group:
            client_ids_in_group = await db["shifts"].distinct("client_id", {"_id": {"$in": shift_ids_in_group}})
            if client_ids_in_group:
                client_shift_ids_g = await db["shifts"].distinct(
                    "_id", {"client_id": {"$in": client_ids_in_group}, "staff_email": {"$exists": True, "$ne": None}}
                )
                if client_shift_ids_g:
                    async for psu in db["shifts_users"].find(
                        {"user_id": p.get("user_id"), "shift_id": {"$in": client_shift_ids_g}, "availability": 1},
                        {"assigned_at": 1}
                    ).sort("assigned_at", -1).limit(1):
                        prior_shifts += 1
                        last_at_client = _time_ago(psu.get("assigned_at"))
                    # Count total
                    prior_shifts = await db["shifts_users"].count_documents(
                        {"user_id": p.get("user_id"), "shift_id": {"$in": client_shift_ids_g}, "availability": 1}
                    )

        work_history = None
        if prior_shifts > 0 and last_at_client:
            work_history = f"{prior_shifts} Shift{'s' if prior_shifts != 1 else ''} · {last_at_client}"
        elif prior_shifts > 0:
            work_history = f"{prior_shifts} Shift{'s' if prior_shifts != 1 else ''}"
        elif last_contacted:
            work_history = last_contacted

        county_id   = str(u["county_id"]) if u.get("county_id") else None
        user_type_id = str(u["user_type_id"]) if u.get("user_type_id") else None

        staff.append({
            "id":                  str(p["_id"]),
            "user_id":             uid_str,
            "xn_user_id":          u.get("xn_user_id"),
            "name":                " ".join(filter(None, [u.get("first_name",""), u.get("last_name","")])).strip() or "—",
            "email":               u.get("email"),
            "phone":               u.get("phone"),
            "designation":         u.get("designation"),
            "rating":              u.get("rating"),
            "status":              u.get("status"),
            "channel":             "Phone",
            "staff_tags":          staff_tags,
            "last_contacted":      last_contacted,
            "visa_hours_remaining":  u.get("consumed_hours") or visa_hours_remaining,
            "work_permit_exemption": u.get("work_permit_exemption"),
            "consumed_hours":        u.get("consumed_hours"),
            "visa_info":             visa_info_map_g.get(str(p.get("user_id", "")), {"status": "cached"} if u.get("consumed_hours") is not None else {"status": "not_called"}),
            "prior_shifts":        prior_shifts,
            "work_history":        work_history,
            "county_id":           county_id,
            "county":              u.get("county"),
            "user_type_id":        user_type_id,
            "requested":           0,
            "in_pool":             1,
            "added_at":            p["added_at"].isoformat() if p.get("added_at") and hasattr(p["added_at"], "isoformat") else None,
            "added_by":            p.get("added_by"),
        })

    return {
        "success":    True,
        "group_id":   payload.group_id,
        "group_name": group.get("name"),
        "total":      len(staff),
        "data":       staff,
    }


# ── POST /shifts-group/detail-full ───────────────────────────────────────────
# Same as /shifts-db/detail but for group shifts.
# Available staff taken from shifts_group_users.availability_details[].availability == 1

class ShiftGroupDetailFullRequest(BaseModel):
    group_id: str
    shift_id: Optional[str] = None  # filter available_staff by this shift_id in availability_details


@router.post(
    "/detail-full",
    summary="Full group shift detail with available staff from availability_details",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def get_shift_group_detail_full(request: Request, payload: ShiftGroupDetailFullRequest):
    """
    Body: { "group_id": "..." }
    Returns full group detail including available_staff enriched from
    shifts_group_users.availability_details[].availability == 1
    """
    db = _get_db()
    if not ObjectId.is_valid(payload.group_id):
        raise HTTPException(status_code=422, detail="Invalid group_id")

    group_oid = ObjectId(payload.group_id)
    group = await db["shifts_group"].find_one({"_id": group_oid})
    if not group:
        raise HTTPException(status_code=404, detail="Shift group not found")

    shift_oids = group.get("shift_ids") or []

    # ── Enrich shifts ─────────────────────────────────────────────────────────
    shifts_data = []
    if shift_oids:
        async for sh in db["shifts"].find(
            {"_id": {"$in": shift_oids}},
            {"name": 1, "shift_code": 1, "date": 1, "start_time": 1,
             "end_time": 1, "location": 1, "user_type": 1, "shift_timing": 1,
             "client_id": 1, "client_name": 1, "is_premium": 1,
             "shift_preferences": 1, "ghost_booking": 1}
        ):
            shifts_data.append(_serialize(sh))

    # ── Pool users ────────────────────────────────────────────────────────────
    pool_docs = await db["shifts_group_pool"].find({"group_id": group_oid}).to_list(5000)
    pool_user_oids = [
        p["user_id"] for p in pool_docs
        if p.get("user_id") and ObjectId.is_valid(str(p.get("user_id","")))
    ]
    pool_user_map: dict = {}
    if pool_user_oids:
        async for u in db["users"].find(
            {"_id": {"$in": pool_user_oids}},
            {"first_name":1,"last_name":1,"email":1,"phone":1,
             "xn_user_id":1,"designation":1,"rating":1,"status":1}
        ):
            pool_user_map[str(u["_id"])] = u

    pool_users = []
    for p in pool_docs:
        uid = str(p.get("user_id",""))
        u   = pool_user_map.get(uid, {})
        pool_users.append({
            "id":          str(p["_id"]),
            "user_id":     uid,
            "name":        " ".join(filter(None,[u.get("first_name",""),u.get("last_name","")])).strip() or "—",
            "email":       u.get("email"),
            "phone":       u.get("phone"),
            "designation": u.get("designation"),
            "rating":      u.get("rating"),
            "added_at":    p["added_at"].isoformat() if p.get("added_at") and hasattr(p["added_at"],"isoformat") else None,
        })

    # ── Available staff from availability_details ─────────────────────────────
    # If shift_id provided: filter to users who have availability==1 for that specific shift
    # Otherwise: any availability_details entry with availability==1
    if payload.shift_id:
        avail_query = {
            "group_id": group_oid,
            "availability_details": {
                "$elemMatch": {
                    "shift_id":    payload.shift_id,
                    "availability": 1,
                }
            },
        }
    else:
        avail_query = {
            "group_id":             group_oid,
            "availability_details": {"$elemMatch": {"availability": 1}},
        }

    avail_su_docs = await db["shifts_group_users"].find(
        avail_query,
        {"user_id":1,"availability_details":1,"conversation_id":1,
         "outreach_id":1,"call_processed_at":1,"response_text":1,"response_time":1}
    ).to_list(length=500)

    avail_user_oids = [
        ObjectId(str(su["user_id"])) for su in avail_su_docs
        if su.get("user_id") and ObjectId.is_valid(str(su.get("user_id","")))
    ]
    avail_user_map: dict = {}
    if avail_user_oids:
        async for u in db["users"].find(
            {"_id": {"$in": avail_user_oids}},
            {"first_name":1,"last_name":1,"email":1,"phone":1,
             "xn_user_id":1,"designation":1,"rating":1,
             "county":1,"county_id":1,"tags":1,"location":1}
        ):
            avail_user_map[str(u["_id"])] = u

    AVAIL_TEXT = {1:"Available",0:"Not Available",3:"Voicemail",4:"Call Not Attended",5:"In Call",6:"Call Not Triggered"}
    from app.routers.staff import _user_coords as _uc_gf

    available_staff = []
    for su in avail_su_docs:
        uid_str = str(su.get("user_id",""))
        u       = avail_user_map.get(uid_str, {})

        raw_tags   = u.get("tags") or []
        staff_tags = [
            {"id": str(t.get("id","")), "name": t.get("name","")} if isinstance(t, dict)
            else {"id":"","name":str(t)} for t in raw_tags
        ]

        # Last contacted
        last_contacted = None
        lc_dt = su.get("call_processed_at")
        if lc_dt and hasattr(lc_dt,"tzinfo"):
            if lc_dt.tzinfo is None:
                lc_dt = lc_dt.replace(tzinfo=timezone.utc)
            diff = int((datetime.now(timezone.utc) - lc_dt).total_seconds())
            if diff < 60:       last_contacted = "just now"
            elif diff < 3600:   last_contacted = f"{diff//60} minute{'s' if diff//60!=1 else ''} ago"
            elif diff < 86400:  last_contacted = f"{diff//3600} hour{'s' if diff//3600!=1 else ''} ago"
            else:               last_contacted = f"{diff//86400} day{'s' if diff//86400!=1 else ''} ago"

        # availability_details — filter to available ones
        avail_details = su.get("availability_details") or []
        available_details = [
            {
                "shift_id":    str(d.get("shift_id","")),
                "date":        d.get("date",""),
                "availability": d.get("availability"),
                "availability_text": AVAIL_TEXT.get(d.get("availability"), "Unknown"),
            }
            for d in avail_details
        ]

        # call_details from shift_booking_bulk_conv via conversation_id
        call_details = None
        conv_id_val  = su.get("conversation_id")
        if conv_id_val:
            conv_gf = await db["shift_booking_bulk_conv"].find_one(
                {"elevenlabs_conversation_id": conv_id_val},
                {"turns":1,"started_at":1,"ended_at":1,"phone":1,
                 "duration_seconds":1,"confidence":1,"round_number":1}
            )
            if conv_gf:
                started_gf = conv_gf.get("started_at")
                ended_gf   = conv_gf.get("ended_at")
                dur_gf     = conv_gf.get("duration_seconds")
                if not dur_gf and started_gf and ended_gf:
                    dur_gf = int((ended_gf - started_gf).total_seconds())
                pt_gf  = started_gf.strftime("%H:%M:%S") if started_gf and hasattr(started_gf,"strftime") else None
                rn_gf  = conv_gf.get("round_number", 1)
                ph_gf  = conv_gf.get("phone") or u.get("phone")
                conf_gf = conv_gf.get("confidence")
                ai_gf  = None
                for turn in reversed(conv_gf.get("turns") or []):
                    if turn.get("role") in ("user","human") and turn.get("message"):
                        t_ts = turn.get("ts")
                        t_t  = t_ts.strftime("%H:%M") if t_ts and hasattr(t_ts,"strftime") else None
                        cp   = f"{int(conf_gf * 100)}% confidence" if conf_gf else None
                        parts = [f'"{turn["message"]}"']
                        if t_t: parts.append(f"at {t_t}")
                        if cp:  parts.append(f"· {cp}")
                        ai_gf = " ".join(parts)
                        break
                call_details = {
                    "called_via": f"{ph_gf} (phone)" if ph_gf else "Phone",
                    "placed_at":  f"{pt_gf} · Round {rn_gf}" if pt_gf else None,
                    "duration":   f"{dur_gf} seconds" if dur_gf else None,
                    "ai_heard":   ai_gf,
                }

        raw_oid = su.get("outreach_id")
        available_staff.append({
            "id":                   uid_str,
            "xn_user_id":           u.get("xn_user_id"),
            "name":                 " ".join(filter(None,[u.get("first_name",""),u.get("last_name","")])).strip() or "—",
            "email":                u.get("email"),
            "phone":                u.get("phone"),
            "designation":          u.get("designation"),
            "rating":               u.get("rating"),
            "county":               u.get("county"),
            "county_id":            str(u["county_id"]) if u.get("county_id") else None,
            "staff_tags":           staff_tags,
            "visa_hours_remaining": "8/24",
            "channel":              "Phone",
            "last_contacted":       last_contacted,
            "response_text":        su.get("response_text"),
            "response_time":        su.get("response_time"),
            "conversation_id":      su.get("conversation_id"),
            "outreach_id":          str(raw_oid) if raw_oid else None,
            "call_details":         call_details,
            "availability_details": available_details,
            # For confirm modal
            "confirm": {
                "staff_label":   f"{' '.join(filter(None,[u.get('first_name',''),u.get('last_name','')])).strip()} · ★ {u.get('rating') or '—'}",
                "rating":        u.get("rating"),
                "confirmed_by":  None,
            },
        })

    # ── Outreach info ─────────────────────────────────────────────────────────
    STATUS_TEXT = {0:"Not Started",1:"Live",2:"Paused",3:"Ended",10:"Completed"}
    latest_outreach = await db["outreach_shift_group"].find_one(
        {"group_id": group_oid}, sort=[("created_at",-1)]
    )
    o_status = latest_outreach.get("outreach_status",0) if latest_outreach else 0

    return {
        "success": True,
        "data": {
            "id":                   str(group["_id"]),
            "name":                 group.get("name"),
            "group_id":             str(group["_id"]),
            "filter_shift_id":      payload.shift_id,
            "shift_count":          len(shifts_data),
            "shifts":               shifts_data,
            "pool_count":           len(pool_users),
            "pool_users":           pool_users,
            "available_count":      len(available_staff),
            "available_staff":      available_staff,
            "outreach_status":      o_status,
            "outreach_status_text": STATUS_TEXT.get(o_status,"Not Started"),
            "outreach_id":          str(latest_outreach["_id"]) if latest_outreach else None,
            "ghost_booking":        1 if group.get("ghost_booking") else 0,
            "created_at":           group["created_at"].isoformat() if group.get("created_at") and hasattr(group["created_at"],"isoformat") else None,
        }
    }