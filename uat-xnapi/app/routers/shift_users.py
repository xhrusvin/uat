import asyncio
import logging
import math
import re
import time
from datetime import datetime, timedelta, timezone
from typing import List, Optional

import httpx
from bson import ObjectId
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel
from pymongo import UpdateOne
from slowapi import Limiter
from slowapi.util import get_remote_address

from app.core.config import settings
from app.core.security import verify_api_key

logger = logging.getLogger(__name__)


def _client_key(request: Request) -> str:
    """Rate-limit key: real client IP behind a proxy/load balancer."""
    xff = request.headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    return get_remote_address(request)


limiter = Limiter(key_func=_client_key)
router = APIRouter(prefix="/shift-users", tags=["Shift Users"])


# ── Shared listing constants ──────────────────────────────────────────────────

# Fields fetched for every candidate user in /list and /list-multi
_LIST_PROJECTION = {
    "first_name": 1, "last_name": 1, "email": 1, "phone": 1,
    "xn_user_id": 1, "designation": 1, "rating": 1,
    "location": 1, "latitude": 1, "longitude": 1, "status": 1,
    "tags": 1, "county_id": 1, "user_type_id": 1, "country_id": 1,
    "visa_hours_used": 1, "visa_hours_total": 1, "banned_clients": 1,
    "gender_id": 1, "work_permit_exemption": 1, "consumed_hours": 1,
    "qqi_status_number": 1, "user_sub_type_oids": 1, "user_sub_type_ids": 1,
    "visa_type_id": 1, "exclusion_cache_by_shift": 1,
}

# Exclusion cache lifetime — a user's schedule can change without us knowing
_EXCLUSION_CACHE_TTL_SECONDS = 15 * 60

# How many exclusion computations run concurrently within a chunk
_EXCLUSION_CONCURRENCY = 10

# Hard ceiling on how many candidate users one request may walk.
# Keeps the CSV exports (per_page=5000) from becoming a full collection scan.
_MAX_SCAN = 5000

# Mongo-side time limit (ms) for the heavy list queries
_MONGO_MAX_TIME_MS = 20000

# Strict availability gating.
# The upstream /ai/shifts/available-staff-list is the ONLY source of candidates
# for /list and /list-multi. When True:
#   * an empty upstream list means "nobody is available" (0 rows), never "no filter"
#   * an unreachable / non-200 upstream makes the endpoint fail with 502 instead
#     of silently returning every Enabled user with a matching designation
#   * a shift with no upstream shift_id fails with 502 for the same reason
# Set to False only to restore the old best-effort behaviour.
_UPSTREAM_REQUIRED = True


def _xn_match_values(xn_ids) -> list:
    """
    Values to use in a users.xn_user_id $in clause.

    Upstream always hands us ids as JSON values we stringify, but users.xn_user_id
    has been seen stored as both a string and an int. Querying with only one type
    silently matches nothing, so we send both forms of every id.
    """
    out: list = []
    seen: set = set()
    for raw in xn_ids:
        s = str(raw).strip()
        if not s or s in seen:
            continue
        seen.add(s)
        out.append(s)
        try:
            out.append(int(s))
        except (TypeError, ValueError):
            pass
    return out


def _enforce_upstream(users: list, allowed: set, where: str) -> list:
    """
    Final guarantee: a user may appear in a response only if their xn_user_id is
    in the upstream available-staff-list. The Mongo clause should already have
    done this — anything dropped here is a bug or a data-type surprise, so it is
    logged loudly rather than passed to the caller.
    """
    if not _UPSTREAM_REQUIRED:
        return users
    kept, dropped = [], []
    for u in users:
        xn = str(u.get("xn_user_id", "")).strip()
        if xn and xn in allowed:
            kept.append(u)
        else:
            dropped.append(str(u.get("_id")))
    if dropped:
        logger.error(
            f"[{where}] dropped {len(dropped)} user(s) absent from available-staff-list: "
            f"{dropped[:20]}"
        )
    return kept

# Match shift user_type against users.designation_lc (indexed, lowercase)
# instead of a case-insensitive regex on users.designation.
# Turn ON only after:
#   db.users.updateMany({designation: {$type: "string"}},
#     [{$set: {designation_lc: {$toLower: {$trim: {input: "$designation"}}}}}])
#   db.users.createIndex({status: 1, designation_lc: 1, first_name: 1})
# and after your user sync job also writes designation_lc.
_USE_DESIGNATION_LC = False


def _designation_clause(user_types: list) -> dict:
    """shifts.user_type == users.designation (exact, case-insensitive)."""
    if _USE_DESIGNATION_LC:
        return {"designation_lc": {"$in": [str(t).strip().lower() for t in user_types]}}
    regs = [{"designation": {"$regex": f"^{re.escape(str(t).strip())}$", "$options": "i"}}
            for t in user_types]
    return regs[0] if len(regs) == 1 else {"$or": regs}


def _get_db():
    from app.db.database import _client
    return _client[settings.MONGODB_DB]


_bg_tasks: set = set()   # keeps background tasks from being garbage-collected


def _json_safe(o):
    """Recursively make a value JSON-encodable (ObjectId, datetime, NaN/inf)."""
    if isinstance(o, ObjectId):
        return str(o)
    if isinstance(o, float):
        return o if math.isfinite(o) else None
    if isinstance(o, dict):
        return {k: _json_safe(v) for k, v in o.items()}
    if isinstance(o, (list, tuple, set)):
        return [_json_safe(v) for v in o]
    if hasattr(o, "isoformat"):
        return o.isoformat()
    return o


def _num(v) -> float:
    """Safe numeric sort key (handles None, strings, junk)."""
    try:
        f = float(v)
        return f if math.isfinite(f) else 0.0
    except (TypeError, ValueError):
        return 0.0


def _serialize(doc: dict) -> dict:
    result = {}
    for k, v in doc.items():
        if isinstance(v, ObjectId):
            result[k] = str(v)
        elif hasattr(v, "isoformat"):
            result[k] = v.isoformat()
        else:
            result[k] = v
    return result


def _resolve_oid(val: str, field: str) -> ObjectId:
    if not ObjectId.is_valid(val):
        raise HTTPException(status_code=422, detail=f"Invalid ObjectId for '{field}': {val}")
    return ObjectId(val)


# ── Request schemas ───────────────────────────────────────────────────────────

class AddUserToShiftRequest(BaseModel):
    user_id:  str
    shift_id: str
    channel:  Optional[str] = "Phone"


class RemoveUserFromShiftRequest(BaseModel):
    id:       str   # user_id (users._id)
    shift_id: str   # shifts._id


class AddUsersToShiftRequest(BaseModel):
    shift_id:  str
    user_ids:  List[str]
    channel:   Optional[str] = "Phone"


# ── ADD single user to shift ──────────────────────────────────────────────────

@router.post(
    "/",
    summary="Add a user to the shift pool (shifts_pool collection)",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def add_user_to_shift(request: Request, payload: AddUserToShiftRequest):
    """
    Adds user to shifts_pool (not shifts_users).
    shifts_users is populated when outreach/create is called.
    Returns 409 if user is already in the pool for this shift.
    """
    db = _get_db()
    now = datetime.now(timezone.utc)

    user_oid  = _resolve_oid(payload.user_id,  "user_id")
    shift_oid = _resolve_oid(payload.shift_id, "shift_id")

    shift = await db["shifts"].find_one({"_id": shift_oid}, {"_id": 1, "shift_code": 1, "name": 1})
    if not shift:
        raise HTTPException(status_code=404, detail=f"Shift {payload.shift_id} not found")

    user = await db["users"].find_one({"_id": user_oid}, {"_id": 1, "first_name": 1, "last_name": 1, "email": 1})
    if not user:
        raise HTTPException(status_code=404, detail=f"User {payload.user_id} not found")

    existing = await db["shifts_pool"].find_one({"shift_id": shift_oid, "user_id": user_oid})
    if existing:
        full_name = " ".join(filter(None, [
            user.get("first_name", ""), user.get("last_name", "")
        ])).strip() or payload.user_id
        shift_code = shift.get("shift_code") or shift.get("name") or payload.shift_id
        raise HTTPException(status_code=409,
            detail=f"{full_name} is already in the pool for shift {shift_code}")

    channel = (payload.channel or "Phone").strip()
    #if channel not in ("Phone", "WhatsApp", "Email", "SMS"):
    if channel not in ("Email", "SMS"):
         raise HTTPException(status_code=422, detail="channel must be Email or SMS. WhatsApp and Phone temporarily disabled")

    doc = {
        "user_id":  user_oid,
        "shift_id": shift_oid,
        "channel":  channel,
        "added_at": now,
        "added_by": "manual",
        "updated_at": now,
    }
    result = await db["shifts_pool"].insert_one(doc)
    doc["_id"] = result.inserted_id

    logger.info(f"shifts_pool: added user={payload.user_id} shift={payload.shift_id}")
    return {"success": True, "message": "User added to shift pool", "data": _serialize(doc)}


# ── ADD multiple users to shift ───────────────────────────────────────────────

@router.post(
    "/bulk",
    summary="Add multiple users to a shift",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def add_users_to_shift_bulk(request: Request, payload: AddUsersToShiftRequest):
    """
    Adds multiple users to a shift in one call.
    Skips duplicates silently. Returns counts of inserted/skipped.
    """
    db = _get_db()
    now = datetime.now(timezone.utc)

    shift_oid = _resolve_oid(payload.shift_id, "shift_id")

    shift = await db["shifts"].find_one({"_id": shift_oid}, {"_id": 1, "shift_code": 1, "name": 1})
    if not shift:
        raise HTTPException(status_code=404, detail=f"Shift {payload.shift_id} not found")

    # Validate all user_ids
    user_oids = []
    invalid = []
    for uid in payload.user_ids:
        if ObjectId.is_valid(uid):
            user_oids.append(ObjectId(uid))
        else:
            invalid.append(uid)

    if invalid:
        raise HTTPException(status_code=422, detail=f"Invalid user_ids: {invalid}")

    # Check which users exist
    existing_users = {
        str(u["_id"])
        async for u in db["users"].find({"_id": {"$in": user_oids}}, {"_id": 1})
    }

    # Check which are already in shifts_pool
    already_added = {
        str(su["user_id"])
        async for su in db["shifts_pool"].find(
            {"shift_id": shift_oid, "user_id": {"$in": user_oids}},
            {"user_id": 1}
        )
    }

    channel = (payload.channel or "Phone").strip()
    #if channel not in ("Phone", "WhatsApp", "Email", "SMS"):
    if channel not in ("Email"):
         #raise HTTPException(status_code=422, detail="Temporarily disabled")
         raise HTTPException(status_code=422, detail="channel must be Email. WhatsApp, SMS, and Phone temporarily disabled")

    # Mark all existing pool users as unselected first
    await db["shifts_pool"].update_many(
        {"shift_id": shift_oid},
        {"$set": {"selected": 0}}
    )

    # Remove users from pool NOT in payload — but keep users who have shifts_users record
    all_pool_users = {
        str(su["user_id"])
        async for su in db["shifts_pool"].find({"shift_id": shift_oid}, {"user_id": 1})
    }
    to_remove = all_pool_users - {str(oid) for oid in user_oids}
    removed = 0
    if to_remove:
        remove_oids = [ObjectId(uid) for uid in to_remove if ObjectId.is_valid(uid)]
        if remove_oids:
            # Protect users who have any shifts_users record for this shift
            protected = {
                str(su["user_id"])
                async for su in db["shifts_users"].find(
                    {"shift_id": shift_oid, "user_id": {"$in": remove_oids}},
                    {"user_id": 1}
                )
            }
            final_remove = [oid for oid in remove_oids if str(oid) not in protected]
            if final_remove:
                res = await db["shifts_pool"].delete_many({"shift_id": shift_oid, "user_id": {"$in": final_remove}})
                removed = res.deleted_count
                logger.info(f"shifts_pool bulk: removed {removed} (protected {len(protected)} with shifts_users)")

    inserted = skipped_dup = skipped_missing = 0
    inserted_ids = []

    for user_oid in user_oids:
        uid_str = str(user_oid)
        if uid_str not in existing_users:
            skipped_missing += 1
            continue
        if uid_str in already_added:
            # Update channel even for existing pool users
            await db["shifts_pool"].update_one(
                {"shift_id": shift_oid, "user_id": user_oid},
                {"$set": {"channel": channel, "updated_at": now}}
            )
            skipped_dup += 1
            continue

        doc = {
            "user_id":    user_oid,
            "shift_id":   shift_oid,
            "channel":    channel,
            "added_at":   now,
            "added_by":   "bulk",
            "updated_at": now,
        }
        result = await db["shifts_pool"].insert_one(doc)
        inserted_ids.append(str(result.inserted_id))
        inserted += 1

    logger.info(f"shifts_pool bulk: shift={payload.shift_id} inserted={inserted} dup={skipped_dup} missing={skipped_missing}")

    # Always update channel and mark as selected for ALL users in payload
    await db["shifts_pool"].update_many(
        {"shift_id": shift_oid, "user_id": {"$in": user_oids}},
        {"$set": {"channel": channel, "selected": 1, "updated_at": now}}
    )

    # Collect all pool _ids for users in payload
    pool_ids = []
    async for pd in db["shifts_pool"].find(
        {"shift_id": shift_oid, "user_id": {"$in": user_oids}},
        {"_id": 1}
    ):
        pool_ids.append(str(pd["_id"]))

    return {
        "success": True,
        "message": f"{inserted + skipped_dup} user(s) added to shift pool",
        "data": {
            "shift_id":             payload.shift_id,
            "inserted":             inserted,
            "removed":              removed,
            "skipped_duplicate":    skipped_dup,
            "skipped_missing_user": skipped_missing,
            "inserted_ids":         inserted_ids,
            "pool_ids":             pool_ids,
        },
    }


# ── LIST users for a shift ────────────────────────────────────────────────────

@router.get(
    "/by-shift/{shift_id}",
    summary="List all users assigned to a shift",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("120/minute")
async def list_shift_users(request: Request, shift_id: str):
    """Returns all shift_users records for a shift, enriched with user details."""
    db = _get_db()
    shift_oid = _resolve_oid(shift_id, "shift_id")

    su_docs = await db["shifts_users"].find({"shift_id": shift_oid}).to_list(500)
    if not su_docs:
        return {"success": True, "total": 0, "shift_id": shift_id, "data": []}

    user_oids = [su["user_id"] for su in su_docs if ObjectId.is_valid(str(su.get("user_id", "")))]
    user_map: dict = {}
    async for u in db["users"].find(
        {"_id": {"$in": user_oids}},
        {"first_name": 1, "last_name": 1, "email": 1, "phone": 1, "xn_user_id": 1, "designation": 1, "rating": 1}
    ):
        user_map[str(u["_id"])] = u

    results = []
    for su in su_docs:
        s = _serialize(su)
        uid_str = str(su.get("user_id", ""))
        u = user_map.get(uid_str, {})
        s["user"] = {
            "user_id":     uid_str,
            "xn_user_id":  u.get("xn_user_id"),
            "name":        " ".join(filter(None, [u.get("first_name",""), u.get("last_name","")])).strip() or "—",
            "email":       u.get("email"),
            "phone":       u.get("phone"),
            "designation": u.get("designation"),
            "rating":      u.get("rating"),
        }
        results.append(s)

    return {"success": True, "total": len(results), "shift_id": shift_id, "data": results}


# ── REMOVE user from shift ────────────────────────────────────────────────────

@router.post(
    "/remove",
    summary="Remove a user from a shift using shift_users._id",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def remove_user_from_shift(request: Request, payload: RemoveUserFromShiftRequest):
    """
    Body: { "id": "<user._id>", "shift_id": "<shift._id>" }
    Removes the user from shifts_pool, shifts_users, and any shifts_group_pool
    where the shift belongs to a group.
    """
    db        = _get_db()
    user_oid  = _resolve_oid(payload.id,       "id")
    shift_oid = _resolve_oid(payload.shift_id, "shift_id")

    # Remove from shifts_pool
    pool_result = await db["shifts_pool"].delete_one({
        "user_id":  user_oid,
        "shift_id": shift_oid,
    })

    # Remove from shifts_users
    su_result = await db["shifts_users"].delete_many({
        "user_id":  user_oid,
        "shift_id": shift_oid,
    })

    # Find any shift groups that contain this shift
    group_oids = []
    async for g in db["shifts_group"].find(
        {"shift_ids": shift_oid},
        {"_id": 1}
    ):
        group_oids.append(g["_id"])

    # Remove from shifts_group_pool and shifts_group_users for each group
    group_pool_removed       = 0
    group_users_removed      = 0

    if group_oids:
        gp_result = await db["shifts_group_pool"].delete_many({
            "group_id": {"$in": group_oids},
            "user_id":  user_oid,
        })
        group_pool_removed = gp_result.deleted_count

        gu_result = await db["shifts_group_users"].delete_many({
            "group_id": {"$in": group_oids},
            "user_id":  user_oid,
        })
        group_users_removed = gu_result.deleted_count

    return {
        "success":                    True,
        "message":                    "User removed from pool, shifts_users, and group pool",
        "user_id":                    payload.id,
        "shift_id":                   payload.shift_id,
        "pool_removed":               pool_result.deleted_count > 0,
        "shifts_users_removed":       su_result.deleted_count,
        "groups_affected":            [str(g) for g in group_oids],
        "group_pool_removed":         group_pool_removed,
        "group_users_removed":        group_users_removed,
    }


# ── Geo / time helpers ────────────────────────────────────────────────────────

def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    R = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2) ** 2
    return round(R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a)), 2)


async def _get_shift_client_coords(db, shift_oid: ObjectId):
    """shifts._id → shifts.client_id → clients.xn_client_id → lat/lng + name"""
    shift = await db["shifts"].find_one({"_id": shift_oid}, {"client_id": 1, "client_name": 1})
    if not shift or not shift.get("client_id"):
        return None
    client = await db["clients"].find_one(
        {"xn_client_id": shift["client_id"]},
        {"latitude": 1, "longitude": 1, "location": 1, "name": 1, "address": 1}
    )
    if not client:
        return None
    # Check top-level lat/lng first, then nested location dict
    lat = client.get("latitude")
    lng = client.get("longitude")
    if (lat is None or lng is None):
        loc = client.get("location") or {}
        lat = loc.get("latitude") or loc.get("lat")
        lng = loc.get("longitude") or loc.get("lng") or loc.get("lon")
    if lat is None or lng is None:
        return None
    try:
        lat_f, lng_f = float(lat), float(lng)
    except (TypeError, ValueError):
        return None
    return {
        "latitude":  lat_f,
        "longitude": lng_f,
        "name":      client.get("name") or shift.get("client_name"),
        "address":   client.get("address"),
    }


def _user_location_coords(u: dict):
    def _pair(lat, lng):
        if lat is None or lng is None:
            return None
        try:
            la, lo = float(lat), float(lng)
        except (TypeError, ValueError):
            return None
        return (la, lo) if math.isfinite(la) and math.isfinite(lo) else None

    loc = u.get("location")
    if isinstance(loc, dict):
        p = _pair(loc.get("latitude") or loc.get("lat"),
                  loc.get("longitude") or loc.get("lng") or loc.get("lon"))
        if p:
            return p
    return _pair(u.get("latitude"), u.get("longitude"))


def _format_time_ago(dt) -> str:
    """Format a datetime as 'just now', 'X minutes ago', 'X hours ago', 'X days ago'."""
    if not dt:
        return None
    if not hasattr(dt, 'tzinfo'):
        return str(dt)
    now = datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    diff = now - dt
    seconds = int(diff.total_seconds())
    if seconds < 60:
        return "just now"
    if seconds < 3600:
        m = seconds // 60
        return f"{m} minute{'s' if m != 1 else ''} ago"
    if seconds < 86400:
        h = seconds // 3600
        return f"{h} hour{'s' if h != 1 else ''} ago"
    d = seconds // 86400
    return f"{d} day{'s' if d != 1 else ''} ago"


def _parse_time(t: str):
    """Parse 'HH:MM' to total minutes from midnight."""
    if not t:
        return None
    try:
        h, m = t.split(":")
        return int(h) * 60 + int(m)
    except Exception:
        return None


def _times_overlap(s1: str, e1: str, s2: str, e2: str) -> bool:
    """Check if two time ranges overlap (handles overnight shifts)."""
    a = _parse_time(s1)
    b = _parse_time(e1)
    c = _parse_time(s2)
    d = _parse_time(e2)
    if None in (a, b, c, d):
        return False
    # Handle overnight: if end < start, add 24h
    if b <= a:
        b += 1440
    if d <= c:
        d += 1440
    return a < d and c < b


def _gap_minutes(e1: str, s2: str) -> int:
    """Gap in minutes between end of shift 1 and start of shift 2."""
    e = _parse_time(e1)
    s = _parse_time(s2)
    if None in (e, s):
        return 9999
    gap = s - e
    if gap < 0:
        gap += 1440
    return gap


def _shift_type(timing: str) -> str:
    """Extract shift type from shift_timing or shift_type field."""
    if not timing:
        return ""
    t = timing.lower()
    if "night" in t:
        return "night"
    if "day" in t or "morning" in t or "afternoon" in t:
        return "day"
    return ""


# ── Exclusion tags ────────────────────────────────────────────────────────────
# NOTE (unchanged from the original, flagged for a follow-up fix):
#   * The "Rule 6" minimum-gap check below sits OUTSIDE the `if same_day:` block,
#     so it evaluates against every shift in the ±10 day window, not just the
#     same or adjacent day as the comment claims.
#   * The threshold is 120 minutes, the tag is named `under_6h_gap`, and
#     /assign's message says "Less than 5 hours". Three different numbers.
#
# /list-multi no longer calls this per-user function — it uses
# _batch_exclusion() further down, which produces the same verdicts with
# 2 queries per batch instead of 2 per user. /list and /assign still use this.

async def _get_user_exclusion_tags(db, user_email: str, target_shift: dict, banned_clients: list = None, user_tags: list = None, user_oid=None) -> list:
    """
    Returns list of exclusion tag strings for a user against a target shift.
    Checks:
      0.  User has exclusion staff tags (Last-Resort Booking, Avoid Booking, …)
      0b. Client banned by staff (banned_clients)
      0c. Level 1 document expired/pending/not_approved
      1.  Same-day overlapping shift
      ...
    """
    if not user_email:
        return []

    tags: list = []

    # ── 0. Check user staff tags ──────────────────────────────────────────────
    EXCLUDED_TAG_NAMES = {
        "last-resort booking",
        "avoid booking",
        "temporarily unavailable",
        "no calls or emails",
        "no bulk emails",
        "no calls",
        "direct bookings only",
        "contact on request only",
    }
    if user_tags:
        for tag in user_tags:
            tag_name = (tag.get("name", "") if isinstance(tag, dict) else str(tag)).lower().strip()
            if tag_name in EXCLUDED_TAG_NAMES:
                tags.append(f"tag:{tag.get('name', tag_name) if isinstance(tag, dict) else tag_name}")
            # Premium Shifts Only — exclude when shift is NOT premium
            if tag_name == "premium shifts only" and not target_shift.get("is_premium"):
                tags.append("tag:Premium Shifts Only")

    # ── 0b. Check if client is banned by this staff (priority) ───────────────
    if banned_clients:
        shift_client_id = str(target_shift.get("client_id", ""))
        for bc in banned_clients:
            bc_id = str(bc.get("id", "")) if isinstance(bc, dict) else str(bc)
            if bc_id and bc_id == shift_client_id:
                # Insert at front for priority, keep any tag: entries after
                tags.insert(0, "Client Banned Staff")
                break

    # Return early if we have any tags so far
    if tags:
        return tags

    # ── 0c. Check Level 1 documents ──────────────────────────────────────────
    if user_oid:
        BAD_STATUSES = {"expired", "pending", "not_approved"}
        level1_doc = await db["documents_new"].find_one(
            {
                "user_id": user_oid,
                "level":   1,
                "status":  {"$in": list(BAD_STATUSES)},
            },
            {"status": 1}
        )
        if level1_doc:
            status = level1_doc.get("status", "invalid")
            return [f"level1_doc_{status}"]

        # ── Rule 6 only: same-day gap < 2 hours ──────────────────────────────────
    target_date  = target_shift.get("date")
    target_start = target_shift.get("start_time", "")
    target_end   = target_shift.get("end_time", "")

    if not target_date or not target_start or not target_end:
        return tags

    # ±1 day window — catches overnight shifts whose date field is the
    # previous calendar day, while excluding all unrelated days
    try:
        if hasattr(target_date, "date"):
            td = target_date
        else:
            td = datetime.strptime(str(target_date)[:10], "%Y-%m-%d")

        date_filter = {
            "date": {
                "$gte": td - timedelta(days=1),
                "$lte": td + timedelta(days=1),
            }
        }
    except Exception:
        return tags

    existing_shifts_raw = await db["shifts"].find(
        {"staff_email": user_email, **date_filter},
        {"date": 1, "start_time": 1, "end_time": 1, "slots": 1, "upstream_status": 1}
    ).to_list(length=200)

    # Only Upcoming shifts count
    existing_shifts = [
        s for s in existing_shifts_raw
        if s.get("upstream_status") == "Upcoming"
    ]

    for es in existing_shifts:
        es_slots = es.get("slots") or []

        # Build time_ranges from slots or top-level fields
        time_ranges = []
        if es_slots:
            for sl in es_slots:
                time_ranges.append({
                    "date":  sl.get("date"),
                    "start": sl.get("start_time", ""),
                    "end":   sl.get("end_time", ""),
                })
        else:
            time_ranges.append({
                "date":  es.get("date"),
                "start": es.get("start_time", ""),
                "end":   es.get("end_time", ""),
            })

        for tr in time_ranges:
            tr_date  = tr["date"]
            tr_start = tr["start"]
            tr_end   = tr["end"]

            # ── MUST be the same calendar day ────────────────────────────────
            if not tr_date or not target_date:
                continue
            try:
                tr_day  = tr_date.date() if hasattr(tr_date, "date") else None
                tgt_day = target_date.date() if hasattr(target_date, "date") else None
                if not tr_day or not tgt_day or tr_day != tgt_day:
                    continue          # different day → skip entirely
            except Exception:
                continue

            if not tr_start or not tr_end:
                continue

            # gap1: existing ends → target starts
            #   e.g. existing 10:00-14:00, target 15:00-20:00 → gap = 60 min ✅
            gap1 = _gap_minutes(tr_end, target_start)

            # gap2: target ends → existing starts
            #   e.g. target 06:00-08:00, existing 09:30-14:00 → gap = 90 min ✅
            gap2 = _gap_minutes(target_end, tr_start)

            if (0 < gap1 < 120) or (0 < gap2 < 120):
                if "under_6h_gap" not in tags:
                    tags.append("under_6h_gap")
                return tags   # no need to check further

    return tags


# ── POST /shift-users/list ────────────────────────────────────────────────────

class ListShiftUsersRequest(BaseModel):
    shift_id:           str
    page:               int = 1
    per_page:           int = 20
    radius:             Optional[float] = None
    order_by:           Optional[str]   = None
    sort:               Optional[str]   = "asc"
    county_multiple:    Optional[list]  = None
    user_type_multiple: Optional[list]  = None
    excluded:           Optional[int]   = None
    in_pool:            Optional[int]   = None
    search:             Optional[str]   = None
    gender_id:          Optional[str]   = None
    gender_multiple:    Optional[list]  = None
    visa_type_id:       Optional[str]   = None
    group_id:           Optional[str]   = None

    qqi_status_number:      Optional[int]   = None
    user_sub_type_multiple: Optional[list]  = None


@router.post(
    "/list",
    summary="List shift_users records for a shift with pagination",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("120/minute")
async def list_shift_users_paginated(request: Request, payload: ListShiftUsersRequest):
    """
    Body: { "shift_id": "<shift_id>", "page": 1, "per_page": 20 }

    Returns Enabled users whose designation matches the shift's user_type
    (exact, case-insensitive), narrowed to the upstream available-staff-list.

    Exclusion tags are computed for the users on the requested page only.
    When excluded / in_pool / radius filters are active the collection is
    walked in chunks and the walk stops as soon as the page is full, so
    per_page=10 costs ~10 exclusion checks, never a full-table pass.
    """
    db        = _get_db()
    shift_oid = _resolve_oid(payload.shift_id, "shift_id")
    skip      = max(0, (payload.page - 1) * payload.per_page)
    limit     = payload.per_page

    order_by = payload.order_by or "name"
    reverse  = (payload.sort or "asc").lower() == "desc"

    # ── Shift ────────────────────────────────────────────────────────────────
    target_shift = await db["shifts"].find_one(
        {"_id": shift_oid},
        {"date": 1, "start_time": 1, "end_time": 1, "shift_timing": 1,
         "shift_type": 1, "slots": 1, "user_type": 1, "client_id": 1,
         "is_premium": 1, "requested_staff_list": 1, "shift_id": 1}
    )
    if not target_shift:
        raise HTTPException(status_code=404, detail=f"Shift {payload.shift_id} not found")

    xn_shift_id = target_shift.get("shift_id")

    # ── Upstream available-staff-list (authoritative candidate set) ──────────
    upstream_xn_ids:       list = []
    upstream_distance_map: dict = {}
    upstream_ok:           bool = False

    if xn_shift_id:
        try:
            import httpx as _httpx
            upstream_url = f"{settings.SHIFT_URL.rstrip('/')}/ai/shifts/available-staff-list"
            upstream_headers = {
                "Api-Key":      settings.SHIFT_INTERNAL_API_KEY,
                "Content-Type": "application/json",
                "Accept":       "application/json",
            }
            async with _httpx.AsyncClient(timeout=30.0) as client:
                resp = await client.post(
                    upstream_url,
                    json={"shift_id": xn_shift_id},
                    headers=upstream_headers,
                )
            if resp.status_code == 200:
                upstream_ok = True
                for s in (resp.json().get("data") or []):
                    xn_id = str(s.get("id", ""))
                    if xn_id:
                        upstream_xn_ids.append(xn_id)
                        upstream_distance_map[xn_id] = s.get("staff_shift_distance")
            else:
                logger.warning(
                    f"[list] upstream available-staff-list status={resp.status_code} "
                    f"shift={xn_shift_id}"
                )
        except Exception as e:
            logger.warning(f"[list] upstream available-staff-list failed: {e}")

    # Without a verified upstream list we cannot tell available staff from the
    # rest of the collection, so we refuse rather than over-report.
    if _UPSTREAM_REQUIRED and not upstream_ok:
        raise HTTPException(
            status_code=502,
            detail=(
                f"Shift {payload.shift_id} has no upstream shift_id — cannot verify staff availability"
                if not xn_shift_id else
                "available-staff-list is unavailable — refusing to list unverified staff"
            ),
        )

    # ── Build the Mongo filter ───────────────────────────────────────────────
    # Collected as $and clauses so no later block can clobber an earlier $or.
    clauses: list = [{"status": "Enabled"}]

    # shifts.user_type  ==  users.designation   (exact, case-insensitive)
    if not payload.user_type_multiple:
        shift_user_type = target_shift.get("user_type")
        if shift_user_type:
            clauses.append(_designation_clause([shift_user_type]))

    # STRICT: candidates are exactly the upstream available-staff-list.
    # An empty list means nobody is available — it must NOT mean "no filter".
    if _UPSTREAM_REQUIRED or upstream_xn_ids:
        clauses.append({"xn_user_id": {"$in": _xn_match_values(upstream_xn_ids)}})

    # Gender
    if payload.gender_multiple:
        _gids = [str(g).strip() for g in payload.gender_multiple if g]
        if _gids:
            clauses.append({"gender_id": {"$in": _gids}})
    elif payload.gender_id:
        clauses.append({"gender_id": payload.gender_id.strip()})

    # Visa type
    if payload.visa_type_id:
        clauses.append({"visa_type_id": payload.visa_type_id.strip()})

    # QQI status
    if payload.qqi_status_number is not None:
        clauses.append({"qqi_status_number": payload.qqi_status_number})

    # User sub type
    if payload.user_sub_type_multiple:
        sub_oids = [ObjectId(str(i)) for i in payload.user_sub_type_multiple
                    if ObjectId.is_valid(str(i))]
        if sub_oids:
            clauses.append({"user_sub_type_oids": {"$in": sub_oids}})

    # County — county_id may be stored as string or ObjectId
    if payload.county_multiple:
        county_values = []
        for c in payload.county_multiple:
            c_str = str(c)
            county_values.append(c_str)
            if ObjectId.is_valid(c_str):
                county_values.append(ObjectId(c_str))
        if county_values:
            clauses.append({"county_id": {"$in": county_values}})

    # Explicit user types — match by user_type_id or by designation name
    if payload.user_type_multiple:
        valid_type_oids = [ObjectId(str(t)) for t in payload.user_type_multiple
                           if ObjectId.is_valid(str(t))]
        if valid_type_oids:
            type_names = []
            async for ut in db["user_types"].find({"_id": {"$in": valid_type_oids}}, {"name": 1}):
                if ut.get("name"):
                    type_names.append(ut["name"])
            clauses.append({"$or": [
                {"user_type_id": {"$in": valid_type_oids}},
                {"designation":  {"$in": type_names}},
            ]})

    # Search — name / email / phone
    if payload.search and payload.search.strip():
        s     = payload.search.strip()
        s_rx  = re.escape(s)
        parts = s.split()
        conds = [
            {"first_name": {"$regex": s_rx, "$options": "i"}},
            {"last_name":  {"$regex": s_rx, "$options": "i"}},
            {"email":      {"$regex": s_rx, "$options": "i"}},
            {"phone":      {"$regex": s_rx, "$options": "i"}},
        ]
        if len(parts) >= 2:
            conds.append({"$and": [
                {"first_name": {"$regex": re.escape(parts[0]),  "$options": "i"}},
                {"last_name":  {"$regex": re.escape(parts[-1]), "$options": "i"}},
            ]})
        clauses.append({"$or": conds})

    user_filter = clauses[0] if len(clauses) == 1 else {"$and": clauses}

    db_total = await db["users"].count_documents(user_filter, maxTimeMS=_MONGO_MAX_TIME_MS)

    # ── Client coords (needed during selection for the radius filter) ────────
    client_data   = await _get_shift_client_coords(db, shift_oid)
    client_coords = (client_data["latitude"], client_data["longitude"]) if client_data else None

    shift_client_info = None
    client_location   = None
    if client_data:
        shift_client_info = {
            "name":             client_data.get("name"),
            "address":          client_data.get("address"),
            "client_latitude":  client_data["latitude"],
            "client_longitude": client_data["longitude"],
        }
        client_location = {
            "latitude":  client_data["latitude"],
            "longitude": client_data["longitude"],
        }

    # ── Exclusion: per-(user, shift) cache + bounded concurrency ─────────────
    _sem          = asyncio.Semaphore(_EXCLUSION_CONCURRENCY)
    _cache_writes: list = []
    _shift_key    = str(shift_oid)
    _now          = datetime.now(timezone.utc)

    # Fetch only THIS shift's cache entry, not the whole growing dict
    _PROJ = {k: v for k, v in _LIST_PROJECTION.items() if k != "exclusion_cache_by_shift"}
    _PROJ[f"exclusion_cache_by_shift.{_shift_key}"] = 1

    def _cached_tags(u: dict):
        """Return cached tags for THIS shift if present and fresh, else None."""
        entry = (u.get("exclusion_cache_by_shift") or {}).get(_shift_key)
        if not isinstance(entry, dict):
            return None
        at = entry.get("at")
        if not isinstance(at, datetime):
            return None
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        if (_now - at).total_seconds() > _EXCLUSION_CACHE_TTL_SECONDS:
            return None
        tags = entry.get("tags")
        return tags if isinstance(tags, list) else None

    async def _exclusion_for(u: dict) -> list:
        cached = _cached_tags(u)
        if cached is not None:
            return cached
        if not (u.get("email") and target_shift):
            return []
        async with _sem:
            tags = await _get_user_exclusion_tags(
                db,
                u.get("email"),
                target_shift,
                u.get("banned_clients") or [],
                u.get("tags") or [],
                u["_id"],
            )
        _cache_writes.append(UpdateOne(
            {"_id": u["_id"]},
            {"$set": {f"exclusion_cache_by_shift.{_shift_key}": {"tags": tags, "at": _now}}},
        ))
        return tags

    async def _annotate(chunk: list) -> None:
        """
        Compute exclusion, pool membership, distance and last-contacted for one
        chunk of candidates. Results are stashed on the user dicts under _keys.
        """
        if not chunk:
            return
        oids = [u["_id"] for u in chunk]

        # pool membership
        pool_ids = {
            str(p["user_id"])
            async for p in db["shifts_pool"].find(
                {"shift_id": shift_oid, "user_id": {"$in": oids}}, {"user_id": 1}
            )
        }

        # last contacted — shifts_users, then shifts_group_users if newer
        lc_map: dict = {}
        async for su in db["shifts_users"].find(
            {"user_id": {"$in": oids}, "call_processed_at": {"$ne": None}},
            {"user_id": 1, "call_processed_at": 1, "channel": 1}
        ).sort("call_processed_at", -1):
            uid = str(su.get("user_id", ""))
            if uid not in lc_map:
                lc_map[uid] = (su.get("call_processed_at"), su.get("channel") or "")

        async for gu in db["shifts_group_users"].find(
            {"user_id": {"$in": oids}, "call_processed_at": {"$ne": None}},
            {"user_id": 1, "call_processed_at": 1, "channel": 1}
        ).sort("call_processed_at", -1):
            uid = str(gu.get("user_id", ""))
            dt  = gu.get("call_processed_at")
            cur = lc_map.get(uid)
            if cur is None or (dt and cur[0] and dt > cur[0]):
                lc_map[uid] = (dt, gu.get("channel") or "")

        # exclusion — concurrent, capped by _sem
        all_tags = await asyncio.gather(*[_exclusion_for(u) for u in chunk])

        for u, tags in zip(chunk, all_tags):
            uid_str = str(u["_id"])
            u["_excl_tags"] = tags
            u["_excluded"]  = 1 if tags else 0
            u["_in_pool"]   = 1 if uid_str in pool_ids else 0
            u["_lc"]        = lc_map.get(uid_str)

            ucoords = _user_location_coords(u)
            dist = None
            if client_coords and ucoords:
                dist = _haversine_km(client_coords[0], client_coords[1],
                                     ucoords[0], ucoords[1])
            xn = str(u.get("xn_user_id", ""))
            if xn and upstream_distance_map.get(xn) is not None:
                dist = upstream_distance_map[xn]
            u["_distance_km"] = dist
            u["_coords"]      = ucoords

    def _keep(u: dict) -> bool:
        if payload.excluded is not None and u.get("_excluded", 0) != payload.excluded:
            return False
        if payload.in_pool is not None and u.get("_in_pool", 0) != payload.in_pool:
            return False
        if payload.radius is not None and client_coords:
            d = u.get("_distance_km")
            if d is not None and d > payload.radius:
                return False
        return True

    # ── Selection ────────────────────────────────────────────────────────────
    _has_local_filter = (payload.excluded is not None
                         or payload.in_pool is not None
                         or payload.radius is not None)

    # These orderings depend on values we compute locally, so the page cannot
    # be taken straight from the DB — the candidate set must be walked.
    _local_sort = order_by in ("distance_km", "rating", "last_contacted")

    db_sort        = [("first_name", -1 if (order_by == "name" and reverse) else 1)]
    scan_truncated = False

    if not _has_local_filter and not _local_sort:
        # Fast path: DB pagination is exact, annotate exactly this page.
        users = await db["users"].find(user_filter, _PROJ) \
            .sort(db_sort).skip(skip).limit(limit).max_time_ms(_MONGO_MAX_TIME_MS) \
            .to_list(length=limit)
        await _annotate(users)
        filtered_total = db_total
        scanned        = len(users)
    else:
        need       = skip + limit
        chunk_size = max(min(limit, 200) * 5, 100)
        # A local sort needs every candidate before it can order them; a plain
        # filter can stop as soon as the requested page is full.
        scan_cap   = min(_MAX_SCAN, 3000 if _local_sort else max(need * 20, 500))

        matched: list = []
        scanned = offset = 0

        while scanned < scan_cap:
            chunk = await db["users"].find(user_filter, _PROJ) \
                .sort(db_sort).skip(offset).limit(chunk_size).max_time_ms(_MONGO_MAX_TIME_MS) \
                .to_list(length=chunk_size)
            if not chunk:
                break
            offset  += len(chunk)
            scanned += len(chunk)

            await _annotate(chunk)
            matched.extend([u for u in chunk if _keep(u)])

            if not _local_sort and len(matched) >= need:
                break

        scan_truncated = scanned >= scan_cap and scanned < db_total

        # Local ordering, applied to everything we walked
        if order_by == "distance_km":
            matched.sort(
                key=lambda u: u.get("_distance_km") if u.get("_distance_km") is not None
                else float("inf"),
                reverse=reverse,
            )
        elif order_by == "rating":
            matched.sort(key=lambda u: _num(u.get("rating")), reverse=reverse)
        elif order_by == "last_contacted":
            _epoch = datetime.min.replace(tzinfo=timezone.utc)

            def _lc_key(u):
                lc = u.get("_lc")
                if not lc or not lc[0]:
                    return _epoch
                dt = lc[0]
                if getattr(dt, "tzinfo", None) is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return dt

            matched.sort(key=_lc_key, reverse=reverse)

        filtered_total = len(matched)
        users          = matched[skip: skip + limit]

    logger.info(
        f"[list] shift={payload.shift_id} designation={target_shift.get('user_type')} "
        f"db_total={db_total} scanned={scanned} matched={filtered_total} page={len(users)}"
    )

    # ══════════════════════════════════════════════════════════════════════════
    #  From here on we only ever touch `users` — the current page.
    # ══════════════════════════════════════════════════════════════════════════
    _upstream_allowed = set(upstream_xn_ids)
    _before = len(users)
    users = _enforce_upstream(users, _upstream_allowed, "list")
    filtered_total -= (_before - len(users))
    user_oids_page = [u["_id"] for u in users]

    # ── Requested staff ──────────────────────────────────────────────────────
    requested_user_ids: set = {
        str(rs.get("staff_id", ""))
        for rs in (target_shift.get("requested_staff_list") or [])
        if rs.get("staff_id")
    }

    # ── checked flag via shifts_group_pool ───────────────────────────────────
    checked_user_set: set = set()
    if payload.group_id and ObjectId.is_valid(str(payload.group_id)) and user_oids_page:
        async for gp in db["shifts_group_pool"].find(
            {"group_id": ObjectId(str(payload.group_id)), "user_id": {"$in": user_oids_page}},
            {"user_id": 1}
        ):
            checked_user_set.add(str(gp["user_id"]))

    # ── Sub type names ───────────────────────────────────────────────────────
    all_sub_oids = [
        ObjectId(str(oid))
        for u in users
        for oid in (u.get("user_sub_type_oids") or [])
        if oid and ObjectId.is_valid(str(oid))
    ]
    sub_type_name_map: dict = {}
    if all_sub_oids:
        async for st in db["user_sub_types"].find({"_id": {"$in": all_sub_oids}}, {"name": 1}):
            sub_type_name_map[str(st["_id"])] = st.get("name", "")

    # ── Visa type names ──────────────────────────────────────────────────────
    visa_type_name_map: dict = {}
    _vt_oids = [ObjectId(str(u["visa_type_id"])) for u in users
                if u.get("visa_type_id") and ObjectId.is_valid(str(u["visa_type_id"]))]
    if _vt_oids:
        async for vt in db["visa_types"].find({"_id": {"$in": _vt_oids}}, {"name": 1}):
            visa_type_name_map[str(vt["_id"])] = vt.get("name", "")

    # ── Visa hours — at most 2 users on this page missing consumed_hours ─────
    visa_info_map: dict = {}
    if xn_shift_id:
        missing = [u for u in users
                   if u.get("xn_user_id") and u.get("consumed_hours") is None][:2]
        if missing:
            try:
                import httpx as _httpx_v
                _visa_url     = f"{settings.USER_API_URL.rstrip('/')}/ai/recruitments/visa-hours"
                _visa_headers = {"Api-Key": settings.USER_EXTERNAL_API_KEY,
                                 "Content-Type": "application/json"}

                async def _fetch_visa(client, u):
                    xn_uid  = u.get("xn_user_id")
                    uid_str = str(u["_id"])
                    try:
                        _vr = await client.get(
                            _visa_url,
                            params={"shift_id": xn_shift_id, "staff_id": xn_uid},
                            headers=_visa_headers,
                        )
                        if _vr.status_code == 200:
                            _vd  = _vr.json().get("data") or {}
                            _upd = {k: _vd[k] for k in ("work_permit_exemption", "consumed_hours")
                                    if k in _vd}
                            if _upd:
                                await db["users"].update_one({"_id": u["_id"]}, {"$set": _upd})
                                u.update(_upd)
                                visa_info_map[uid_str] = {"status": "fetched", "data": _vd}
                            else:
                                visa_info_map[uid_str] = {"status": "empty_response", "data": _vd}
                        else:
                            visa_info_map[uid_str] = {"status": f"http_{_vr.status_code}",
                                                      "error": _vr.text[:200]}
                    except Exception as _e:
                        logger.error(f"[visa] {xn_uid}: {_e}")
                        visa_info_map[uid_str] = {"status": "error", "error": str(_e)}

                async with _httpx_v.AsyncClient(timeout=10.0) as _vc:
                    await asyncio.gather(*[_fetch_visa(_vc, u) for u in missing])
            except Exception as _e2:
                logger.error(f"[visa] outer: {_e2}")

    # ── County / user_type name maps ─────────────────────────────────────────
    county_name_to_id:        dict = {}
    county_oid_to_name:       dict = {}
    designation_to_type_id:   dict = {}
    designation_to_type_name: dict = {}
    type_id_to_name:          dict = {}

    users_needing_county = [u for u in users if not u.get("county_id") and u.get("country_id")]
    users_needing_type   = [u for u in users if not u.get("user_type_id") and u.get("designation")]

    if users_needing_county:
        raw_cids   = list({str(u["country_id"]) for u in users_needing_county if u.get("country_id")})
        valid_oids = [ObjectId(c) for c in raw_cids if ObjectId.is_valid(c)]
        if valid_oids:
            async for co in db["county"].find({"_id": {"$in": valid_oids}}, {"_id": 1, "name": 1}):
                county_name_to_id[str(co["_id"])]  = str(co["_id"])
                county_oid_to_name[str(co["_id"])] = co.get("name", "")

    existing_county_oids = list({
        ObjectId(str(u["county_id"])) for u in users
        if u.get("county_id") and ObjectId.is_valid(str(u["county_id"]))
    })
    if existing_county_oids:
        async for co in db["county"].find({"_id": {"$in": existing_county_oids}}, {"_id": 1, "name": 1}):
            county_oid_to_name[str(co["_id"])] = co.get("name", "")

    if users_needing_type:
        designations = list({u["designation"] for u in users_needing_type if u.get("designation")})
        async for ut in db["user_types"].find({"name": {"$in": designations}}, {"_id": 1, "name": 1}):
            designation_to_type_id[ut["name"]]   = str(ut["_id"])
            designation_to_type_name[ut["name"]] = ut["name"]

    existing_type_oids = list({
        ObjectId(str(u["user_type_id"])) for u in users
        if u.get("user_type_id") and ObjectId.is_valid(str(u["user_type_id"]))
    })
    if existing_type_oids:
        async for ut in db["user_types"].find({"_id": {"$in": existing_type_oids}}, {"_id": 1, "name": 1}):
            type_id_to_name[str(ut["_id"])] = ut.get("name", "")

    # ── Prior shifts at this client ──────────────────────────────────────────
    shift_client_id          = target_shift.get("client_id")
    prior_shifts_map:         dict = {}
    last_shift_at_client_map: dict = {}

    if user_oids_page:
        if shift_client_id:
            client_shift_ids = await db["shifts"].distinct(
                "_id", {"client_id": shift_client_id,
                        "staff_email": {"$exists": True, "$ne": None}}
            )
            if client_shift_ids:
                async for psu in db["shifts_users"].find(
                    {"user_id": {"$in": user_oids_page},
                     "shift_id": {"$in": client_shift_ids},
                     "availability": 1},
                    {"user_id": 1, "assigned_at": 1}
                ):
                    uid = str(psu.get("user_id", ""))
                    prior_shifts_map[uid] = prior_shifts_map.get(uid, 0) + 1
                    assigned = psu.get("assigned_at")
                    if assigned and (uid not in last_shift_at_client_map
                                     or assigned > last_shift_at_client_map[uid]):
                        last_shift_at_client_map[uid] = assigned
        else:
            async for ps in db["shifts_users"].aggregate([
                {"$match": {"user_id": {"$in": user_oids_page}, "availability": 1}},
                {"$group": {"_id": "$user_id", "count": {"$sum": 1}}},
            ]):
                prior_shifts_map[str(ps["_id"])] = ps["count"]

    # ── Build the response rows ──────────────────────────────────────────────
    results = []
    _backfill: list = []

    for u in users:
        uid_str = str(u["_id"])
        ucoords = u.get("_coords")

        # staff tags
        staff_tags = [
            {"id": str(t.get("id", "")), "name": t.get("name", "")} if isinstance(t, dict)
            else {"id": "", "name": str(t)}
            for t in (u.get("tags") or [])
        ]

        # last contacted
        last_contacted = None
        lc_entry = u.get("_lc")
        if lc_entry:
            lc_dt, lc_channel = lc_entry
            last_contacted = _format_time_ago(lc_dt)
            if last_contacted and lc_channel:
                last_contacted = f"{last_contacted} · {lc_channel}"

        # county
        county_id = county_name = None
        if u.get("county_id"):
            county_id   = str(u["county_id"])
            county_name = county_oid_to_name.get(county_id)
        elif u.get("country_id"):
            cid_str = str(u["country_id"])
            if cid_str in county_name_to_id:
                county_id   = county_name_to_id[cid_str]
                county_name = county_oid_to_name.get(county_id)
                _backfill.append(UpdateOne(
                    {"_id": u["_id"]}, {"$set": {"county_id": ObjectId(county_id)}}
                ))

        # user type — designation is the source of truth for the display name;
        # user_type_id is only used to attach an id, never to override the name.
        # (A user's stored user_type_id can disagree with their designation, so
        #  we never let it decide the name.)
        user_type_id = user_type_name = None
        if u.get("designation"):
            user_type_name = u["designation"]
            if u["designation"] in designation_to_type_id:
                # Correct id resolved from the designation → backfill it.
                user_type_id = designation_to_type_id[u["designation"]]
                if not u.get("user_type_id") or str(u["user_type_id"]) != user_type_id:
                    _backfill.append(UpdateOne(
                        {"_id": u["_id"]}, {"$set": {"user_type_id": ObjectId(user_type_id)}}
                    ))
            elif u.get("user_type_id"):
                # No matching user_types doc — keep whatever id is stored.
                user_type_id = str(u["user_type_id"])
        elif u.get("user_type_id"):
            user_type_id   = str(u["user_type_id"])
            user_type_name = type_id_to_name.get(user_type_id)

        # visa hours
        visa_used  = u.get("visa_hours_used")
        visa_total = u.get("visa_hours_total")
        consumed   = u.get("consumed_hours")
        visa_hours_remaining = consumed if consumed is not None else (
            f"{visa_used}/{visa_total}" if visa_used is not None and visa_total else None
        )

        # work history
        prior_shifts      = prior_shifts_map.get(uid_str, 0)
        last_at_client_dt = last_shift_at_client_map.get(uid_str) if shift_client_id else None
        last_at_client    = _format_time_ago(last_at_client_dt) if last_at_client_dt else None
        _plural           = "s" if prior_shifts != 1 else ""
        if prior_shifts > 0 and last_at_client:
            work_history = f"{prior_shifts} Shift{_plural} · {last_at_client}"
        elif prior_shifts > 0:
            work_history = f"{prior_shifts} Shift{_plural}"
        elif last_at_client:
            work_history = f"0 Shifts · {last_at_client}"
        else:
            work_history = "0 Shifts"

        sub_oids = u.get("user_sub_type_oids") or []
        results.append(_json_safe({
            "id":                    uid_str,
            "xn_user_id":            u.get("xn_user_id"),
            "name":                  " ".join(filter(None, [u.get("first_name", ""),
                                                            u.get("last_name", "")])).strip() or "—",
            "email":                 u.get("email"),
            "phone":                 u.get("phone"),
            "designation":           u.get("designation"),
            "rating":                u.get("rating"),
            "channel":               "Phone",
            "staff_tags":            staff_tags,
            "last_contacted":        last_contacted,
            "visa_hours_remaining":  visa_hours_remaining,
            "work_permit_exemption": u.get("work_permit_exemption"),
            "consumed_hours":        u.get("consumed_hours"),
            "visa_info":             visa_info_map.get(
                                        uid_str,
                                        {"status": "cached"} if u.get("consumed_hours") is not None
                                        else {"status": "not_called"}),
            "gender_id":             str(u["gender_id"]) if u.get("gender_id") else None,
            "qqi_status_number":     u.get("qqi_status_number"),
            "user_sub_type_ids":     u.get("user_sub_type_ids") or [],
            "user_sub_type_oids":    [str(oid) for oid in sub_oids],
            "user_sub_types":        ([{"id": str(oid), "name": sub_type_name_map.get(str(oid), "")}
                                       for oid in sub_oids if ObjectId.is_valid(str(oid))]
                                      or [{"id": None, "name": n}
                                          for n in (u.get("user_sub_type_ids") or []) if n]),
            "visa_type_id":          u.get("visa_type_id"),
            "visa_type_name":        visa_type_name_map.get(str(u.get("visa_type_id", "")))
                                     if u.get("visa_type_id") else None,
            "prior_shifts":          prior_shifts,
            "work_history":          work_history,
            "status":                u.get("status"),
            "county_id":             county_id,
            "county":                county_name,
            "user_type_id":          user_type_id,
            "user_type":             user_type_name,
            "user_latitude":         ucoords[0] if ucoords else None,
            "user_longitude":        ucoords[1] if ucoords else None,
            "distance_km":           u.get("_distance_km"),
            "excluded":              u.get("_excluded", 0),
            "exclusion_tags":        u.get("_excl_tags") or [],
            "requested":             1 if uid_str in requested_user_ids else 0,
            "in_pool":               u.get("_in_pool", 0),
            "checked":               1 if uid_str in checked_user_set else 0,
        }))

    # Name sort within the page (DB already ordered by first_name; this makes
    # the full display name authoritative). Other orderings were applied above.
    if order_by == "name":
        results.sort(key=lambda r: r["name"].lower(), reverse=reverse)

    # ── Flush writes ─────────────────────────────────────────────────────────
    if _cache_writes:
        try:
            await db["users"].bulk_write(_cache_writes, ordered=False)
        except Exception as e:
            logger.warning(f"[list] exclusion cache write failed: {e}")

    if _backfill:
        try:
            await db["users"].bulk_write(_backfill, ordered=False)
        except Exception as e:
            logger.warning(f"[list] county/user_type backfill failed: {e}")

    return {
        "success":             True,
        "total":               filtered_total,
        "db_total":            db_total,
        "upstream_available":  len(upstream_xn_ids),
        "upstream_ok":         upstream_ok,
        "scanned":             scanned,
        "scan_truncated":      scan_truncated,
        "exclusions_computed": len(_cache_writes),
        "page":                payload.page,
        "per_page":            payload.per_page,
        "shift_id":            payload.shift_id,
        "shift_user_type":     target_shift.get("user_type"),
        "shift_client":        shift_client_info,
        "client_location":     client_location,
        "radius":              payload.radius,
        "order_by":            order_by,
        "sort":                payload.sort or "asc",
        "data":                results,
    }


# ── POST /shift-users/list/export ─────────────────────────────────────────────

@router.post(
    "/list/export",
    summary="Export shift users list as CSV",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("10/minute")
async def export_shift_users_list(request: Request, payload: ListShiftUsersRequest):
    """Same payload as /list — exports matching users as CSV."""
    import csv, io
    from fastapi.responses import StreamingResponse

    payload.page     = 1
    payload.per_page = _MAX_SCAN

    result = await list_shift_users_paginated(request, payload)
    users  = result.get("data", [])

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["#", "Name", "Email", "Phone", "Designation", "County",
                     "Distance (km)", "Rating", "Excluded", "Exclusion Tags",
                     "Prior Shifts", "In Pool", "Requested"])

    for i, u in enumerate(users, 1):
        writer.writerow([
            i,
            u.get("name", ""),
            u.get("email", ""),
            u.get("phone", ""),
            u.get("designation", ""),
            u.get("county", ""),
            u.get("distance_km", ""),
            u.get("rating", ""),
            u.get("excluded", ""),
            ", ".join(u.get("exclusion_tags") or []),
            u.get("prior_shifts", ""),
            u.get("in_pool", ""),
            u.get("requested", ""),
        ])

    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=shift_users_{payload.shift_id}.csv"}
    )


# ── POST /shift-users/assign ──────────────────────────────────────────────────

class AssignStaffRequest(BaseModel):
    shift_id:          str
    user_id:           str
    session_user_id:   Optional[str] = None   # session_users.id (upstream string ID)
    session_user_name: Optional[str] = None   # fallback: match session_users.name


@router.post(
    "/assign",
    summary="Assign a staff member to a shift (sets staff_email and assigned_staff)",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def assign_staff_to_shift(request: Request, payload: AssignStaffRequest):
    """
    Body: { "shift_id": "<shift._id>", "user_id": "<user._id>" }
    Sets shifts.staff_email = users.email and shifts.assigned_staff = users full name.
    """
    db = _get_db()

    user_oid  = _resolve_oid(payload.user_id,  "user_id")
    shift_oid = _resolve_oid(payload.shift_id, "shift_id")

    # Fetch user
    user = await db["users"].find_one(
        {"_id": user_oid},
        {"first_name": 1, "last_name": 1, "email": 1, "xn_user_id": 1,
         "designation": 1, "rating": 1, "banned_clients": 1, "tags": 1}
    )
    if not user:
        raise HTTPException(status_code=404, detail=f"User {payload.user_id} not found")

    # Fetch shift
    shift = await db["shifts"].find_one({"_id": shift_oid}, {"_id": 1, "shift_code": 1, "name": 1, "shift_id": 1})
    if not shift:
        raise HTTPException(status_code=404, detail=f"Shift {payload.shift_id} not found")

    xn_shift_id = shift.get("shift_id")
    xn_user_id  = user.get("xn_user_id")

    # ── Resolve session_user_id from session_users collection ─────────────────
    # session_users.id is the upstream string ID (synced from administration-user-list).
    # Priority 1: match session_users.id directly with payload.session_user_id
    # Priority 2: fallback — match session_users.name with payload.session_user_name
    resolved_session_user_id: Optional[str] = None

    raw_sid   = (payload.session_user_id   or "").strip()
    raw_sname = (payload.session_user_name or "").strip()

    if raw_sid:
        # Match session_users.id (string field from upstream, e.g. "67ee949503d9854bfb0e3b93")
        su_doc = await db["session_users"].find_one(
            {"id": raw_sid},
            {"id": 1, "name": 1}
        )
        if su_doc:
            resolved_session_user_id = str(su_doc["id"])
            logger.info(f"[assign] session_user resolved by id={raw_sid}")
        else:
            logger.warning(f"[assign] session_user id={raw_sid} not found, trying name fallback")

        # If id lookup failed, try name fallback
        if not resolved_session_user_id and raw_sname:
            su_doc = await db["session_users"].find_one(
                {"name": {"$regex": f"^{raw_sname}$", "$options": "i"}},
                {"id": 1, "name": 1}
            )
            if su_doc:
                resolved_session_user_id = str(su_doc["id"])
                logger.info(f"[assign] session_user resolved by name='{raw_sname}' -> id={resolved_session_user_id}")
            else:
                logger.warning(f"[assign] session_user name='{raw_sname}' not found in session_users")

    elif raw_sname:
        # No session_user_id provided at all — go straight to name lookup
        su_doc = await db["session_users"].find_one(
            {"name": {"$regex": f"^{raw_sname}$", "$options": "i"}},
            {"id": 1, "name": 1}
        )
        if su_doc:
            resolved_session_user_id = str(su_doc["id"])
            logger.info(f"[assign] session_user resolved by name='{raw_sname}' -> id={resolved_session_user_id}")
        else:
            logger.warning(f"[assign] session_user name='{raw_sname}' not found in session_users")

    # ── Call upstream assign-staff-with-checks ────────────────────────────────
    if not xn_shift_id or not xn_user_id:
        raise HTTPException(
            status_code=422,
            detail=f"Missing upstream IDs — shift_id={xn_shift_id} staff_id={xn_user_id}"
        )

    # Build upstream payload — include session_user_id only when resolved
    upstream_json: dict = {"shift_id": xn_shift_id, "staff_id": xn_user_id}
    if resolved_session_user_id:
        upstream_json["session_user_id"] = resolved_session_user_id

    import httpx as _httpx
    upstream_url = f"{settings.SHIFT_URL.rstrip('/')}/ai/shifts/assign-staff-with-checks"
    upstream_headers = {
        "Api-Key":      settings.SHIFT_INTERNAL_API_KEY,
        "Content-Type": "application/json",
        "Accept":       "application/json",
    }
    logger.info(
        f"[assign] upstream={upstream_url} shift_id={xn_shift_id} staff_id={xn_user_id}"
        f" session_user_id={resolved_session_user_id}"
    )

    try:
        async with _httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.post(
                upstream_url,
                json=upstream_json,
                headers=upstream_headers
            )
        try:
            upstream_body = resp.json()
        except Exception:
            upstream_body = {}
        logger.info(f"[assign] upstream status={resp.status_code} body={upstream_body}")

        if resp.status_code != 200 or not upstream_body.get("success"):
            msg = upstream_body.get("message") or f"Upstream failed (status {resp.status_code})"
            return {
                "success":         False,
                "message":         msg,
                "upstream_status": resp.status_code,
                "upstream_data":   upstream_body.get("data"),
            }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Upstream error: {str(e)}")

    email      = user.get("email") or ""
    full_name  = " ".join(filter(None, [user.get("first_name",""), user.get("last_name","")])).strip() or "—"
    now        = datetime.now(timezone.utc)

    # Check exclusion conditions before assigning
    target_shift = await db["shifts"].find_one(
        {"_id": shift_oid},
        {"date": 1, "start_time": 1, "end_time": 1, "shift_timing": 1,
         "shift_type": 1, "slots": 1, "client_id": 1, "is_premium": 1}
    ) or {}
    exclusion_tags = await _get_user_exclusion_tags(
        db, email, target_shift,
        user.get("banned_clients") or [], user.get("tags") or [], user_oid
    ) if email and target_shift else []

    if exclusion_tags:
        tag_messages = {
            "Client Banned Staff":      "Staff has banned this client",
            "banned_client":            "Staff has banned this client",
            "level1_doc_expired":       "Level 1 certificate is expired",
            "level1_doc_pending":       "Level 1 certificate is pending approval",
            "level1_doc_not_approved":  "Level 1 certificate is not approved",
            "overlap":                  "User has an overlapping shift on the same day",
            "duplicate_day":            "User already has a day shift on this date",
            "duplicate_night":          "User already has a night shift on this date",
            "consecutive_day_night":    "User has both day and night shifts on this date",
            "exceeds_16h":              "Assignment would exceed 16 consecutive hours",
            "under_6h_gap":             "Less than 2 hours gap between shifts",
        }
        reasons = [
            tag_messages.get(t, t.replace("tag:", "Staff tag: ") if t.startswith("tag:") else t)
            for t in exclusion_tags
        ]
        raise HTTPException(
            status_code=409,
            detail={
                "message":        "Cannot assign — exclusion conditions triggered",
                "exclusion_tags": exclusion_tags,
                "reasons":        reasons,
            }
        )

    # Update shift with assigned staff
    await db["shifts"].update_one(
        {"_id": shift_oid},
        {"$set": {
            "staff_email":     email,
            "assigned_staff":  full_name,
            "staff_id":        str(user_oid),
            "assigned_at":     now,
            "updated_at":      now,
            "status":          "Upcoming",
            "upstream_status": "Upcoming",
        }}
    )

    # Clear cached visa hours and the exclusion cache — the user's schedule just
    # changed, so every cached (user, shift) verdict is now stale.
    await db["users"].update_one(
        {"_id": user_oid},
        {"$unset": {
            "work_permit_exemption":    "",
            "consumed_hours":           "",
            "exclusion_cache_by_shift": "",
            "exclusion_cache":          "",   # legacy key
            "exclusion_cache_at":       "",   # legacy key
        }}
    )

    logger.info(f"Assigned user={payload.user_id} ({email}) to shift={payload.shift_id}")

    return {
        "success":           True,
        "message":           f"{full_name} assigned to shift",
        "shift_id":          payload.shift_id,
        "user_id":           payload.user_id,
        "assigned_staff":    full_name,
        "staff_email":       email,
        "designation":       user.get("designation"),
        "rating":            user.get("rating"),
        "assigned_at":       now.isoformat(),
        "session_user_id":   resolved_session_user_id,
    }


# ══════════════════════════════════════════════════════════════════════════════
#  POST /shift-users/list-multi   (OPTIMIZED)
#
#  What changed vs. the previous version
#    1. Exclusion is BATCHED: 2 Mongo queries per batch of users instead of 2
#       per user (_batch_exclusion).
#    2. Exclusion is LAZY: radius / in_pool filters run first (cheap), and
#       exclusion is computed only for survivors — or only for the final page
#       when `excluded` is not a filter.
#    3. No skip(offset) chunk walk: one bounded query for the slow path.
#    4. Independent awaits run concurrently (asyncio.gather).
#    5. last-contacted uses $group instead of streaming every row.
#    6. Upstream available-staff-list is cached 60s on a pooled httpx client.
#    7. Shifts fetched once (was twice); county lookups merged.
#    8. Cache / backfill writes happen in a background task.
#
#  Stability fixes
#    * Only the primary shift's exclusion-cache entry is projected (the whole
#      exclusion_cache_by_shift dict grows without bound).
#    * Mongo queries carry maxTimeMS.
#    * Rows are passed through _json_safe (ObjectId / datetime / NaN).
#    * Coordinate parsing and rating sort tolerate bad data.
#    * Background flush task is referenced so it can't be garbage-collected.
#
#  Speed
#    * Upstream, client coords and group lookups run concurrently.
#    * Slow path scans with a lean projection; full rows loaded for the page only.
#    * Per-stage timings logged (timings_ms=...).
#    * Optional: _USE_DESIGNATION_LC (indexed designation match) and
#      _UPSTREAM_STALE (stale-while-revalidate upstream cache), both OFF.
# ══════════════════════════════════════════════════════════════════════════════

class ListMultiShiftUsersRequest(BaseModel):
    shift_ids:          list                    # shifts._id strings
    group_id:           Optional[str]   = None  # also check shifts_group_pool
    page:               int = 1
    per_page:           int = 20
    radius:             Optional[float] = None
    order_by:           Optional[str]   = None
    sort:               Optional[str]   = "asc"
    county_multiple:    Optional[list]  = None
    user_type_multiple: Optional[list]  = None
    excluded:           Optional[int]   = None
    in_pool:            Optional[int]   = None  # 1 = in pool for ANY shift or the group
    gender_id:          Optional[str]   = None
    gender_multiple:    Optional[list]  = None

    qqi_status_number:      Optional[int]   = None
    user_sub_type_multiple: Optional[list]  = None
    visa_type_id:           Optional[str]   = None
    search:                 Optional[str]   = None


# ── Shared HTTP client + upstream cache ──────────────────────────────────────

_UPSTREAM_FRESH = 60   # seconds: served from cache without any refresh
# Seconds a cached list may still be served while it refreshes in the
# background. 0 = disabled (always wait for upstream once FRESH expires).
# Set to e.g. 300 to trade up to 5 minutes of staleness for speed.
_UPSTREAM_STALE = 0
_upstream_cache: dict = {}  # xn_shift_id -> (monotonic_ts, rows)
_upstream_refreshing: set = set()
_http: Optional[httpx.AsyncClient] = None


def _http_client() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(
            timeout=httpx.Timeout(10.0, connect=3.0),
            limits=httpx.Limits(max_connections=50, max_keepalive_connections=20),
        )
    return _http


async def _refresh_available_staff(xn_shift_id: str) -> tuple:
    """Returns (ok, rows). ok=False means the list could not be verified —
    an empty rows list with ok=True legitimately means 'nobody available'."""
    try:
        resp = await _http_client().post(
            f"{settings.SHIFT_URL.rstrip('/')}/ai/shifts/available-staff-list",
            json={"shift_id": xn_shift_id},
            headers={
                "Api-Key":      settings.SHIFT_INTERNAL_API_KEY,
                "Content-Type": "application/json",
                "Accept":       "application/json",
            },
        )
        if resp.status_code == 200:
            rows = resp.json().get("data") or []
            if len(_upstream_cache) > 500:
                _upstream_cache.clear()
            _upstream_cache[xn_shift_id] = (time.monotonic(), rows)
            return True, rows
        logger.warning(f"[list-multi] upstream {xn_shift_id} status={resp.status_code}")
    except Exception as e:
        logger.warning(f"[list-multi] upstream {xn_shift_id}: {e}")
    finally:
        _upstream_refreshing.discard(xn_shift_id)
    return False, []


async def _fetch_available_staff(xn_shift_id: str) -> tuple:
    hit = _upstream_cache.get(xn_shift_id)
    age = (time.monotonic() - hit[0]) if hit else None
    if hit and age < _UPSTREAM_FRESH:
        return True, hit[1]
    if hit and _UPSTREAM_STALE and age < _UPSTREAM_STALE:
        if xn_shift_id not in _upstream_refreshing:
            _upstream_refreshing.add(xn_shift_id)
            t = asyncio.create_task(_refresh_available_staff(xn_shift_id))
            _bg_tasks.add(t)
            t.add_done_callback(_bg_tasks.discard)
        return True, hit[1]
    return await _refresh_available_staff(xn_shift_id)


# ── Batched exclusion ────────────────────────────────────────────────────────

_EXCLUDED_TAG_NAMES = frozenset({
    "last-resort booking", "avoid booking", "temporarily unavailable",
    "no calls or emails", "no bulk emails", "no calls",
    "direct bookings only", "contact on request only",
})
_BAD_DOC_STATUSES = ["expired", "pending", "not_approved"]


def _static_exclusion(u: dict, target_shift: dict) -> list:
    """Steps 0 and 0b of _get_user_exclusion_tags — pure in-memory, no DB."""
    tags: list = []
    for tag in (u.get("tags") or []):
        raw = tag.get("name", "") if isinstance(tag, dict) else str(tag)
        low = raw.lower().strip()
        if low in _EXCLUDED_TAG_NAMES:
            tags.append(f"tag:{raw if isinstance(tag, dict) else low}")
        if low == "premium shifts only" and not target_shift.get("is_premium"):
            tags.append("tag:Premium Shifts Only")

    shift_client_id = str(target_shift.get("client_id", ""))
    for bc in (u.get("banned_clients") or []):
        bc_id = str(bc.get("id", "")) if isinstance(bc, dict) else str(bc)
        if bc_id and bc_id == shift_client_id:
            tags.insert(0, "Client Banned Staff")
            break
    return tags


def _has_gap_conflict(existing_shifts: list, target_shift: dict) -> bool:
    target_date = target_shift.get("date")
    t_start = target_shift.get("start_time", "")
    t_end   = target_shift.get("end_time", "")
    tgt_day = target_date.date() if hasattr(target_date, "date") else None
    if not tgt_day:
        return False

    for es in existing_shifts:
        slots = es.get("slots") or []
        ranges = (
            [(sl.get("date"), sl.get("start_time", ""), sl.get("end_time", "")) for sl in slots]
            if slots else
            [(es.get("date"), es.get("start_time", ""), es.get("end_time", ""))]
        )
        for r_date, r_start, r_end in ranges:
            if not r_date or not hasattr(r_date, "date") or r_date.date() != tgt_day:
                continue
            if not r_start or not r_end:
                continue
            gap1 = _gap_minutes(r_end, t_start)
            gap2 = _gap_minutes(t_end, r_start)
            if (0 < gap1 < 120) or (0 < gap2 < 120):
                return True
    return False


async def _batch_exclusion(db, users: list, target_shift: dict) -> dict:
    """
    Same verdicts as _get_user_exclusion_tags, but 2 queries for the whole batch
    instead of 2 per user. Returns {str(user._id): tags}.
    """
    out: dict = {}
    if not target_shift:
        return {str(u["_id"]): [] for u in users}

    pending = []
    for u in users:
        uid = str(u["_id"])
        if not u.get("email"):
            out[uid] = []
            continue
        tags = _static_exclusion(u, target_shift)
        if tags:
            out[uid] = tags
        else:
            pending.append(u)
    if not pending:
        return out

    # Level-1 documents — one query
    bad_docs: dict = {}
    async for d in db["documents_new"].find(
        {"user_id": {"$in": [u["_id"] for u in pending]},
         "level": 1, "status": {"$in": _BAD_DOC_STATUSES}},
        {"user_id": 1, "status": 1},
    ):
        bad_docs.setdefault(d["user_id"], d.get("status", "invalid"))

    still = []
    for u in pending:
        if u["_id"] in bad_docs:
            out[str(u["_id"])] = [f"level1_doc_{bad_docs[u['_id']]}"]
        else:
            still.append(u)
    if not still:
        return out

    # Gap check — one query
    td = target_shift.get("date")
    if not td or not target_shift.get("start_time") or not target_shift.get("end_time"):
        for u in still:
            out[str(u["_id"])] = []
        return out
    try:
        if not hasattr(td, "date"):
            td = datetime.strptime(str(td)[:10], "%Y-%m-%d")
        date_filter = {"$gte": td - timedelta(days=1), "$lte": td + timedelta(days=1)}
    except Exception:
        for u in still:
            out[str(u["_id"])] = []
        return out

    by_email: dict = {}
    async for s in db["shifts"].find(
        {"staff_email": {"$in": [u["email"] for u in still]},
         "date": date_filter, "upstream_status": "Upcoming"},
        {"staff_email": 1, "date": 1, "start_time": 1, "end_time": 1, "slots": 1},
    ):
        by_email.setdefault(s["staff_email"], []).append(s)

    for u in still:
        conflict = _has_gap_conflict(by_email.get(u["email"], []), target_shift)
        out[str(u["_id"])] = ["under_6h_gap"] if conflict else []
    return out


# ── Other batched lookups ────────────────────────────────────────────────────

async def _last_contacted(db, oids: list, shift_oids: list, group_oids: list) -> dict:
    """{uid: (datetime, channel)} — newest of shifts_users / shifts_group_users."""
    def _pipe(match):
        return [
            {"$match": match},
            {"$sort": {"call_processed_at": -1}},
            {"$group": {"_id": "$user_id",
                        "at": {"$first": "$call_processed_at"},
                        "channel": {"$first": "$channel"}}},
        ]

    su_match = {"user_id": {"$in": oids}, "shift_id": {"$in": shift_oids},
                "call_processed_at": {"$ne": None}}
    gu_match = {"user_id": {"$in": oids}, "call_processed_at": {"$ne": None}}
    if group_oids:
        gu_match["group_id"] = {"$in": group_oids}

    async def _run(coll, match):
        return [r async for r in db[coll].aggregate(_pipe(match))]

    su_rows, gu_rows = await asyncio.gather(
        _run("shifts_users", su_match), _run("shifts_group_users", gu_match)
    )

    lc: dict = {str(r["_id"]): (r["at"], r.get("channel") or "") for r in su_rows}
    for r in gu_rows:
        uid, dt = str(r["_id"]), r["at"]
        cur = lc.get(uid)
        if cur is None or (dt and cur[0] and dt > cur[0]):
            lc[uid] = (dt, r.get("channel") or "")
    return lc


async def _pool_ids(db, oids: list, shift_oids: list, group_oids: list) -> set:
    async def _a():
        return {str(p["user_id"]) async for p in db["shifts_pool"].find(
            {"shift_id": {"$in": shift_oids}, "user_id": {"$in": oids}}, {"user_id": 1})}

    async def _b():
        if not group_oids:
            return set()
        return {str(p["user_id"]) async for p in db["shifts_group_pool"].find(
            {"group_id": {"$in": group_oids}, "user_id": {"$in": oids}}, {"user_id": 1})}

    a, b = await asyncio.gather(_a(), _b())
    return a | b


async def _names(db, coll: str, oids) -> dict:
    oids = list(oids)
    if not oids:
        return {}
    return {str(d["_id"]): d.get("name", "")
            async for d in db[coll].find({"_id": {"$in": oids}}, {"name": 1})}


async def _name_maps(db, users: list) -> dict:
    sub_oids, visa_oids, county_oids, type_oids = set(), set(), set(), set()
    need_type_designations = set()
    for u in users:
        for o in (u.get("user_sub_type_oids") or []):
            if o and ObjectId.is_valid(str(o)):
                sub_oids.add(ObjectId(str(o)))
        if u.get("visa_type_id") and ObjectId.is_valid(str(u["visa_type_id"])):
            visa_oids.add(ObjectId(str(u["visa_type_id"])))
        for k in ("county_id", "country_id"):          # country_id is the legacy fallback
            if u.get(k) and ObjectId.is_valid(str(u[k])):
                county_oids.add(ObjectId(str(u[k])))
        if u.get("user_type_id") and ObjectId.is_valid(str(u["user_type_id"])):
            type_oids.add(ObjectId(str(u["user_type_id"])))
        elif u.get("designation"):
            need_type_designations.add(u["designation"])

    async def _desig():
        if not need_type_designations:
            return {}
        return {ut["name"]: str(ut["_id"]) async for ut in db["user_types"].find(
            {"name": {"$in": list(need_type_designations)}}, {"_id": 1, "name": 1})}

    sub, visa, county, types, desig = await asyncio.gather(
        _names(db, "user_sub_types", sub_oids),
        _names(db, "visa_types", visa_oids),
        _names(db, "county", county_oids),
        _names(db, "user_types", type_oids),
        _desig(),
    )
    return {"sub": sub, "visa": visa, "county": county,
            "type_by_id": types, "designation_to_type_id": desig}


async def _client_coords_for(db, shift: dict):
    if not shift or not shift.get("client_id"):
        return None
    client = await db["clients"].find_one(
        {"xn_client_id": shift["client_id"]},
        {"latitude": 1, "longitude": 1, "location": 1},
    )
    if not client:
        return None
    lat, lng = client.get("latitude"), client.get("longitude")
    if lat is None or lng is None:
        loc = client.get("location") or {}
        lat = loc.get("latitude") or loc.get("lat")
        lng = loc.get("longitude") or loc.get("lng") or loc.get("lon")
    if lat is None or lng is None:
        return None
    try:
        return (float(lat), float(lng))
    except (TypeError, ValueError):
        return None


async def _resolve_group_oids(db, payload, shift_oids: list) -> list:
    if payload.group_id and ObjectId.is_valid(str(payload.group_id)):
        return [ObjectId(str(payload.group_id))]
    return [g["_id"] async for g in db["shifts_group"].find(
        {"shift_ids": {"$in": shift_oids}}, {"_id": 1})]


async def _designation_breakdown(db, shift_user_types: list, upstream_ids: set,
                                 strict: bool = True):
    clauses: list = [{"status": "Enabled"}]
    if shift_user_types:
        clauses.append({"designation": {"$in": shift_user_types}})
    # Strict: the breakdown counts only upstream-available staff, so the tab
    # counts can never exceed what the list itself can return.
    if strict or upstream_ids:
        clauses.append({"xn_user_id": {"$in": _xn_match_values(upstream_ids)}})
    flt = clauses[0] if len(clauses) == 1 else {"$and": clauses}

    rows, total = [], 0
    async for row in db["users"].aggregate([
        {"$match": flt},
        {"$group": {"_id": {"$ifNull": ["$designation", "Unknown"]},
                    "user_type_id": {"$first": "$user_type_id"},
                    "count": {"$sum": 1}}},
        {"$sort": {"count": -1}},
    ], maxTimeMS=_MONGO_MAX_TIME_MS):
        rows.append({"designation": row["_id"],
                     "user_type_id": str(row["user_type_id"]) if row.get("user_type_id") else None,
                     "count": row["count"]})
        total += row["count"]
    return rows, total


async def _build_user_filter(db, payload, shift_user_types: list, upstream_ids: set,
                             strict: bool = True) -> dict:
    clauses: list = [{"status": "Enabled"}]

    # shifts.user_type == users.designation (exact, case-insensitive)
    if not payload.user_type_multiple and shift_user_types:
        clauses.append(_designation_clause(shift_user_types))
    # STRICT: candidates are exactly the union of the upstream available-staff
    # lists. An empty union means nobody is available, not "no filter".
    if strict or upstream_ids:
        clauses.append({"xn_user_id": {"$in": _xn_match_values(upstream_ids)}})

    if payload.gender_multiple:
        g = [str(x).strip() for x in payload.gender_multiple if x]
        if g:
            clauses.append({"gender_id": {"$in": g}})
    elif payload.gender_id:
        clauses.append({"gender_id": payload.gender_id.strip()})

    if payload.visa_type_id:
        clauses.append({"visa_type_id": payload.visa_type_id.strip()})
    if payload.qqi_status_number is not None:
        clauses.append({"qqi_status_number": payload.qqi_status_number})

    if payload.user_sub_type_multiple:
        subs = [ObjectId(str(i)) for i in payload.user_sub_type_multiple if ObjectId.is_valid(str(i))]
        if subs:
            clauses.append({"user_sub_type_oids": {"$in": subs}})

    # County — stored as string or ObjectId
    if payload.county_multiple:
        vals = []
        for c in payload.county_multiple:
            vals.append(str(c))
            if ObjectId.is_valid(str(c)):
                vals.append(ObjectId(str(c)))
        if vals:
            clauses.append({"county_id": {"$in": vals}})

    # Explicit user types
    if payload.user_type_multiple:
        type_oids = [ObjectId(str(t)) for t in payload.user_type_multiple if ObjectId.is_valid(str(t))]
        if type_oids:
            type_names = [ut["name"] async for ut in db["user_types"].find(
                {"_id": {"$in": type_oids}}, {"name": 1}) if ut.get("name")]
            clauses.append({"$or": [{"user_type_id": {"$in": type_oids}},
                                    {"designation": {"$in": type_names}}]})

    # Search
    if payload.search and payload.search.strip():
        s = payload.search.strip()
        rx = re.escape(s)
        parts = s.split()
        conds = [{f: {"$regex": rx, "$options": "i"}} for f in ("first_name", "last_name", "email", "phone")]
        if len(parts) >= 2:
            conds.append({"$and": [
                {"first_name": {"$regex": re.escape(parts[0]), "$options": "i"}},
                {"last_name": {"$regex": re.escape(parts[-1]), "$options": "i"}},
            ]})
        clauses.append({"$or": conds})

    return clauses[0] if len(clauses) == 1 else {"$and": clauses}


def _build_row_multi(u: dict, maps: dict, requested_ids: set, prior_map: dict, backfill: list) -> dict:
    uid = str(u["_id"])
    coords = u.get("_coords")

    staff_tags = [
        {"id": str(t.get("id", "")), "name": t.get("name", "")} if isinstance(t, dict)
        else {"id": "", "name": str(t)}
        for t in (u.get("tags") or [])
    ]

    last_contacted = None
    if u.get("_lc"):
        dt, ch = u["_lc"]
        last_contacted = _format_time_ago(dt)
        if last_contacted and ch:
            last_contacted = f"{last_contacted} · {ch}"

    # county
    county_id = county_name = None
    if u.get("county_id"):
        county_id = str(u["county_id"])
        county_name = maps["county"].get(county_id)
    elif u.get("country_id"):
        cid = str(u["country_id"])
        if cid in maps["county"]:
            county_id, county_name = cid, maps["county"][cid]
            backfill.append(UpdateOne({"_id": u["_id"]}, {"$set": {"county_id": ObjectId(cid)}}))

    # user type — designation decides the name
    user_type_id = user_type_name = None
    if u.get("designation"):
        user_type_name = u["designation"]
        resolved = maps["designation_to_type_id"].get(u["designation"])
        if resolved:
            user_type_id = resolved
            if not u.get("user_type_id") or str(u["user_type_id"]) != resolved:
                backfill.append(UpdateOne({"_id": u["_id"]}, {"$set": {"user_type_id": ObjectId(resolved)}}))
        elif u.get("user_type_id"):
            user_type_id = str(u["user_type_id"])
    elif u.get("user_type_id"):
        user_type_id = str(u["user_type_id"])
        user_type_name = maps["type_by_id"].get(user_type_id)

    visa_used, visa_total, consumed = u.get("visa_hours_used"), u.get("visa_hours_total"), u.get("consumed_hours")
    visa_hours_remaining = consumed if consumed is not None else (
        f"{visa_used}/{visa_total}" if visa_used is not None and visa_total else None)

    prior = prior_map.get(uid, 0)
    plural = "s" if prior != 1 else ""
    if prior > 0 and last_contacted:
        work_history = f"{prior} Shift{plural} · {last_contacted}"
    elif prior > 0:
        work_history = f"{prior} Shift{plural}"
    else:
        work_history = last_contacted  # None when never contacted

    sub_oids = u.get("user_sub_type_oids") or []
    return {
        "id":                    uid,
        "xn_user_id":            u.get("xn_user_id"),
        "name":                  " ".join(filter(None, [u.get("first_name", ""),
                                                        u.get("last_name", "")])).strip() or "—",
        "email":                 u.get("email"),
        "phone":                 u.get("phone"),
        "designation":           u.get("designation"),
        "rating":                u.get("rating"),
        "channel":               "Phone",
        "staff_tags":            staff_tags,
        "last_contacted":        last_contacted,
        "visa_hours_remaining":  visa_hours_remaining,
        "work_permit_exemption": u.get("work_permit_exemption"),
        "consumed_hours":        consumed,
        "qqi_status_number":     u.get("qqi_status_number"),
        "gender_id":             str(u["gender_id"]) if u.get("gender_id") else None,
        "user_sub_type_ids":     u.get("user_sub_type_ids") or [],
        "user_sub_type_oids":    [str(o) for o in sub_oids],
        "user_sub_types":        ([{"id": str(o), "name": maps["sub"].get(str(o), "")}
                                   for o in sub_oids if ObjectId.is_valid(str(o))]
                                  or [{"id": None, "name": n}
                                      for n in (u.get("user_sub_type_ids") or []) if n]),
        "visa_type_id":          u.get("visa_type_id"),
        "visa_type_name":        maps["visa"].get(str(u.get("visa_type_id", "")))
                                 if u.get("visa_type_id") else None,
        "prior_shifts":          prior,
        "work_history":          work_history,
        "status":                u.get("status"),
        "county_id":             county_id,
        "county":                county_name,
        "user_type_id":          user_type_id,
        "user_type":             user_type_name,
        "user_latitude":         coords[0] if coords else None,
        "user_longitude":        coords[1] if coords else None,
        "distance_km":           u.get("_distance_km"),
        "excluded":              u.get("_excluded", 0),
        "exclusion_tags":        u.get("_excl_tags") or [],
        "requested":             1 if uid in requested_ids else 0,
        "in_pool":               u.get("_in_pool", 0),
    }


@router.post(
    "/list-multi/export",
    summary="Export list-multi shift users as CSV",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("10/minute")
async def export_shift_users_list_multi(request: Request, payload: ListMultiShiftUsersRequest):
    """Same payload as /list-multi — exports matching users as CSV."""
    import csv, io
    from fastapi.responses import StreamingResponse

    payload.page     = 1
    payload.per_page = _MAX_SCAN

    result = await list_shift_users_multi(request, payload)
    users  = result.get("data", [])

    buf    = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["#", "Name", "Email", "Phone", "Designation", "County",
                     "Distance (km)", "Rating", "Excluded", "Exclusion Tags",
                     "Prior Shifts", "In Pool", "Requested"])

    for i, u in enumerate(users, 1):
        writer.writerow([
            i,
            u.get("name", ""),
            u.get("email", ""),
            u.get("phone", ""),
            u.get("designation", ""),
            u.get("county", ""),
            u.get("distance_km", ""),
            u.get("rating", ""),
            u.get("excluded", ""),
            ", ".join(u.get("exclusion_tags") or []),
            u.get("prior_shifts", ""),
            u.get("in_pool", ""),
            u.get("requested", ""),
        ])

    buf.seek(0)
    shift_label = "_".join(payload.shift_ids[:2]) if payload.shift_ids else "multi"
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename=shift_users_{shift_label}.csv"},
    )


@router.post(
    "/list-multi",
    summary="List users for multiple shifts with same enrichment as /list",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def list_shift_users_multi(request: Request, payload: ListMultiShiftUsersRequest):
    """
    Body: { "shift_ids": ["<id1>", "<id2>", ...], "page": 1, "per_page": 20, ... }

    Candidates are Enabled users whose designation matches any of the shifts'
    user_type values (exact, case-insensitive), narrowed to the union of the
    upstream available-staff-lists.

    Exclusion is evaluated against the FIRST shift_id (the primary). It is
    computed lazily: cheap filters (radius, pool) run first, and exclusion is
    computed only for the survivors — or only for the requested page when
    `excluded` is not a filter.
    """
    db = _get_db()

    # Stage timings (ms since request start) — logged at the end
    _t0 = time.perf_counter()
    _marks: dict = {}

    def _mark(name: str) -> None:
        _marks[name] = round((time.perf_counter() - _t0) * 1000)

    if not payload.shift_ids:
        raise HTTPException(status_code=400, detail="shift_ids must not be empty")

    shift_oids = []
    for sid in payload.shift_ids:
        if not ObjectId.is_valid(str(sid)):
            raise HTTPException(status_code=422, detail=f"Invalid shift_id: {sid}")
        shift_oids.append(ObjectId(str(sid)))

    primary_oid = shift_oids[0]
    skip        = max(0, (payload.page - 1) * payload.per_page)
    limit       = payload.per_page

    order_by = payload.order_by or "name"
    reverse  = (payload.sort or "asc").lower() == "desc"

    # ── Shifts: ONE query (was two) ──────────────────────────────────────────
    shift_docs = await db["shifts"].find(
        {"_id": {"$in": shift_oids}},
        {"user_type": 1, "requested_staff_list": 1, "shift_id": 1, "date": 1,
         "start_time": 1, "end_time": 1, "client_id": 1, "is_premium": 1},
    ).to_list(length=100)
    if not shift_docs:
        raise HTTPException(status_code=404, detail="No shifts found for the given shift_ids")

    shift_user_types = list({s["user_type"] for s in shift_docs if s.get("user_type")})

    # Primary shift — exclusion + distance are measured against this one
    target_shift = next((s for s in shift_docs if s["_id"] == primary_oid), {})
    _mark("shifts")

    # ── Upstream + client coords + groups, all at once ───────────────────────
    # (coords and groups don't depend on upstream, so don't wait for it)
    xn_ids = [s["shift_id"] for s in shift_docs if s.get("shift_id")]
    upstream_xn_ids:       set  = set()
    upstream_distance_map: dict = {}
    upstream_results, client_coords, group_oids = await asyncio.gather(
        asyncio.gather(*[_fetch_available_staff(x) for x in xn_ids]),
        _client_coords_for(db, target_shift),
        _resolve_group_oids(db, payload, shift_oids),
    )
    _mark("upstream")
    for ok, batch in upstream_results:
        if not ok:
            continue
        for s in batch:
            uid = str(s.get("id", ""))
            if uid:
                upstream_xn_ids.add(uid)
                if s.get("staff_shift_distance") is not None:
                    upstream_distance_map[uid] = s["staff_shift_distance"]

    # Every shift must contribute a verified list, otherwise the union is
    # incomplete and we would show staff nobody vouched for (or hide staff who
    # are in fact available). Fail loudly instead.
    _missing_xn = [str(s["_id"]) for s in shift_docs if not s.get("shift_id")]
    _failed_xn  = [x for x, (ok, _) in zip(xn_ids, upstream_results) if not ok]
    if _UPSTREAM_REQUIRED and (_missing_xn or _failed_xn):
        raise HTTPException(
            status_code=502,
            detail={
                "message":                "available-staff-list could not be verified "
                                          "for every shift — refusing to list unverified staff",
                "shifts_without_xn_id":   _missing_xn,
                "upstream_failed_shifts": _failed_xn,
            },
        )

    user_filter = await _build_user_filter(
        db, payload, shift_user_types, upstream_xn_ids, strict=_UPSTREAM_REQUIRED
    )

    # ── Independent lookups, concurrently ────────────────────────────────────
    db_total, (designation_list, designation_total) = await asyncio.gather(
        db["users"].count_documents(user_filter, maxTimeMS=_MONGO_MAX_TIME_MS),
        _designation_breakdown(db, shift_user_types, upstream_xn_ids,
                               strict=_UPSTREAM_REQUIRED),
    )
    _mark("counts")
    client_location = ({"latitude": client_coords[0], "longitude": client_coords[1]}
                       if client_coords else None)

    # ── Per-user helpers ─────────────────────────────────────────────────────
    _shift_key   = str(primary_oid)
    _now         = datetime.now(timezone.utc)
    cache_writes: list = []

    # Fetch only THIS shift's cache entry, not the whole growing dict
    _PROJ = {k: v for k, v in _LIST_PROJECTION.items() if k != "exclusion_cache_by_shift"}
    _PROJ[f"exclusion_cache_by_shift.{_shift_key}"] = 1

    # Slow path scans many users: fetch only what filtering / sorting /
    # exclusion needs, then load the full projection for the page only.
    _SCAN_PROJ = {
        "first_name": 1, "email": 1, "xn_user_id": 1, "rating": 1,
        "location": 1, "latitude": 1, "longitude": 1,
        "tags": 1, "banned_clients": 1,
        f"exclusion_cache_by_shift.{_shift_key}": 1,
    }

    def _prep(u: dict) -> None:
        """Cheap, DB-free: coords + distance."""
        coords = _user_location_coords(u)
        dist = None
        if client_coords and coords:
            dist = _haversine_km(client_coords[0], client_coords[1], coords[0], coords[1])
        xn = str(u.get("xn_user_id", ""))
        if xn and upstream_distance_map.get(xn) is not None:
            dist = upstream_distance_map[xn]
        u["_coords"], u["_distance_km"] = coords, dist

    def _radius_ok(u: dict) -> bool:
        d = u.get("_distance_km")
        return d is None or d <= payload.radius

    def _cached_tags(u: dict):
        entry = (u.get("exclusion_cache_by_shift") or {}).get(_shift_key)
        if not isinstance(entry, dict) or entry.get("at") is None:
            return None
        at = entry["at"]
        if not isinstance(at, datetime):
            return None
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        if (_now - at).total_seconds() > _EXCLUSION_CACHE_TTL_SECONDS:
            return None
        tags = entry.get("tags")
        return tags if isinstance(tags, list) else None

    async def _attach_exclusion(us: list) -> None:
        fresh = []
        for u in us:
            if "_excl_tags" in u:
                continue
            c = _cached_tags(u)
            if c is not None:
                u["_excl_tags"], u["_excluded"] = c, 1 if c else 0
            else:
                fresh.append(u)
        if not fresh:
            return
        res = await _batch_exclusion(db, fresh, target_shift)
        for u in fresh:
            tags = res.get(str(u["_id"]), [])
            u["_excl_tags"], u["_excluded"] = tags, 1 if tags else 0
            if u.get("email") and target_shift:
                cache_writes.append(UpdateOne(
                    {"_id": u["_id"]},
                    {"$set": {f"exclusion_cache_by_shift.{_shift_key}": {"tags": tags, "at": _now}}},
                ))

    async def _attach_pool(us: list) -> None:
        todo = [u for u in us if "_in_pool" not in u]
        if not todo:
            return
        ids = await _pool_ids(db, [u["_id"] for u in todo], shift_oids, group_oids)
        for u in todo:
            u["_in_pool"] = 1 if str(u["_id"]) in ids else 0

    async def _attach_lc(us: list) -> None:
        todo = [u for u in us if "_lc" not in u]
        if not todo:
            return
        lc = await _last_contacted(db, [u["_id"] for u in todo], shift_oids, group_oids)
        for u in todo:
            u["_lc"] = lc.get(str(u["_id"]))

    # ── Selection ────────────────────────────────────────────────────────────
    _has_local_filter = (payload.excluded is not None
                         or payload.in_pool is not None
                         or payload.radius is not None)
    _local_sort = order_by in ("distance_km", "rating", "last_contacted")

    db_sort        = [("first_name", -1 if (order_by == "name" and reverse) else 1)]
    scan_truncated = False

    if not _has_local_filter and not _local_sort:
        # Fast path: exact DB pagination
        users = await db["users"].find(user_filter, _PROJ) \
            .sort(db_sort).skip(skip).limit(limit).max_time_ms(_MONGO_MAX_TIME_MS) \
            .to_list(length=limit)
        for u in users:
            _prep(u)
        filtered_total = db_total
        scanned        = len(users)
    else:
        need     = skip + limit
        scan_cap = min(_MAX_SCAN, 3000 if _local_sort else max(need * 20, 500))

        # ONE bounded query instead of a skip(offset) chunk walk
        cands = await db["users"].find(user_filter, _SCAN_PROJ) \
            .sort(db_sort).limit(scan_cap).max_time_ms(_MONGO_MAX_TIME_MS) \
            .to_list(length=scan_cap)
        scanned        = len(cands)
        scan_truncated = scanned >= scan_cap and scanned < db_total
        for u in cands:
            _prep(u)

        # cheapest filters first
        if payload.radius is not None and client_coords:
            cands = [u for u in cands if _radius_ok(u)]

        if payload.in_pool is not None:
            await _attach_pool(cands)
            cands = [u for u in cands if u["_in_pool"] == payload.in_pool]

        # most expensive filter last, only on survivors
        if payload.excluded is not None:
            if _local_sort:
                await _attach_exclusion(cands)
                matched = [u for u in cands if u["_excluded"] == payload.excluded]
            else:
                matched, step = [], 200
                for i in range(0, len(cands), step):
                    part = cands[i:i + step]
                    await _attach_exclusion(part)
                    matched.extend(u for u in part if u["_excluded"] == payload.excluded)
                    if len(matched) >= need:
                        break
        else:
            matched = cands

        if order_by == "distance_km":
            matched.sort(
                key=lambda u: u["_distance_km"] if u.get("_distance_km") is not None
                else float("inf"),
                reverse=reverse,
            )
        elif order_by == "rating":
            matched.sort(key=lambda u: _num(u.get("rating")), reverse=reverse)
        elif order_by == "last_contacted":
            await _attach_lc(matched)
            _epoch = datetime.min.replace(tzinfo=timezone.utc)

            def _lc_key(u):
                lc = u.get("_lc")
                if not lc or not lc[0]:
                    return _epoch
                dt = lc[0]
                return dt if getattr(dt, "tzinfo", None) else dt.replace(tzinfo=timezone.utc)

            matched.sort(key=_lc_key, reverse=reverse)

        filtered_total = len(matched)
        users          = matched[skip: skip + limit]

        # Hydrate the page with the full projection (computed _keys are kept)
        if users:
            full = {d["_id"]: d async for d in db["users"].find(
                {"_id": {"$in": [u["_id"] for u in users]}}, _PROJ)}
            for u in users:
                for k, v in (full.get(u["_id"]) or {}).items():
                    u.setdefault(k, v)

    _mark("select")

    # Final guarantee: nothing outside the upstream available-staff-list ships.
    _before = len(users)
    users = _enforce_upstream(users, upstream_xn_ids, "list-multi")
    filtered_total -= (_before - len(users))

    # ── Page-only enrichment, all concurrent ─────────────────────────────────
    user_oids_page = [u["_id"] for u in users]

    async def _prior_shifts() -> dict:
        if not user_oids_page:
            return {}
        return {str(r["_id"]): r["count"] async for r in db["shifts_users"].aggregate([
            {"$match": {"user_id": {"$in": user_oids_page}, "availability": 1}},
            {"$group": {"_id": "$user_id", "count": {"$sum": 1}}},
        ])}

    maps, prior_map, _, _, _ = await asyncio.gather(
        _name_maps(db, users),
        _prior_shifts(),
        _attach_exclusion(users),
        _attach_pool(users),
        _attach_lc(users),
    )
    _mark("enrich")

    logger.info(
        f"[list-multi] shifts={len(shift_oids)} types={shift_user_types} "
        f"db_total={db_total} scanned={scanned} matched={filtered_total} page={len(users)} "
        f"timings_ms={_marks}"
    )

    # Requested staff, union across all shifts
    requested_ids: set = {
        str(rs.get("staff_id", ""))
        for s in shift_docs
        for rs in (s.get("requested_staff_list") or [])
        if rs.get("staff_id")
    }

    backfill: list = []
    results = [_json_safe(_build_row_multi(u, maps, requested_ids, prior_map, backfill))
               for u in users]
    if order_by == "name":
        results.sort(key=lambda r: r["name"].lower(), reverse=reverse)

    # ── Flush writes in the background (don't block the response) ────────────
    async def _flush():
        for label, ops in (("exclusion cache", cache_writes),
                           ("county/user_type backfill", backfill)):
            if ops:
                try:
                    await db["users"].bulk_write(ops, ordered=False)
                except Exception as e:
                    logger.warning(f"[list-multi] {label} write failed: {e}")

    _t = asyncio.create_task(_flush())
    _bg_tasks.add(_t)
    _t.add_done_callback(_bg_tasks.discard)

    return {
        "success":             True,
        "total":               designation_total,
        "db_total":            db_total,
        "filtered_total":      filtered_total,
        "upstream_available":  len(upstream_xn_ids),
        "scanned":             scanned,
        "scan_truncated":      scan_truncated,
        "exclusions_computed": len(cache_writes),
        "page":                payload.page,
        "per_page":            payload.per_page,
        "shift_ids":           [str(o) for o in shift_oids],
        "primary_shift_id":    str(primary_oid),
        "shift_user_types":    shift_user_types,
        "group_ids":           [str(g) for g in group_oids],
        "client_location":     client_location,
        "radius":              payload.radius,
        "order_by":            order_by,
        "sort":                payload.sort or "asc",
        "by_designation":      designation_list,
        "data":                results,
    }


# ── Recommended indexes (run once) ───────────────────────────────────────────
# db.users.create_index([("status", 1), ("xn_user_id", 1), ("first_name", 1)])
# db.users.create_index([("status", 1), ("designation", 1), ("first_name", 1)])
# db.shifts.create_index([("staff_email", 1), ("upstream_status", 1), ("date", 1)])
# db.documents_new.create_index([("user_id", 1), ("level", 1), ("status", 1)])
# db.shifts_pool.create_index([("shift_id", 1), ("user_id", 1)])
# db.shifts_group_pool.create_index([("group_id", 1), ("user_id", 1)])
# db.shifts_users.create_index([("user_id", 1), ("shift_id", 1), ("call_processed_at", -1)])
# db.shifts_users.create_index([("user_id", 1), ("availability", 1)])
# db.shifts_group_users.create_index([("user_id", 1), ("group_id", 1), ("call_processed_at", -1)])


# ── POST /shift-users/confirm ─────────────────────────────────────────────────

class ConfirmStaffRequest(BaseModel):
    shift_id: str   # shifts._id
    staff_id: str   # users._id


@router.post(
    "/confirm",
    summary="Save staff confirmation to requested_confirm collection",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def confirm_staff(request: Request, payload: ConfirmStaffRequest):
    """
    Body: { "shift_id": "<shift._id>", "staff_id": "<user._id>" }
    Saves to requested_confirm collection and updates shifts.assigned_staff.
    """
    db = _get_db()

    shift_oid = _resolve_oid(payload.shift_id, "shift_id")
    user_oid  = _resolve_oid(payload.staff_id,  "staff_id")

    shift = await db["shifts"].find_one({"_id": shift_oid},
        {"_id": 1, "shift_code": 1, "name": 1, "date": 1,
         "start_time": 1, "end_time": 1, "client_id": 1, "client_name": 1, "user_type": 1})
    if not shift:
        raise HTTPException(status_code=404, detail="Shift not found")

    user = await db["users"].find_one({"_id": user_oid},
        {"first_name": 1, "last_name": 1, "email": 1, "phone": 1,
         "xn_user_id": 1, "designation": 1, "rating": 1})
    if not user:
        raise HTTPException(status_code=404, detail="Staff not found")

    now       = datetime.now(timezone.utc)
    full_name = " ".join(filter(None, [user.get("first_name",""), user.get("last_name","")])).strip() or "—"
    email     = user.get("email") or ""

    doc = {
        "shift_id":      shift_oid,
        "staff_id":      user_oid,
        "xn_user_id":    user.get("xn_user_id"),
        "staff_name":    full_name,
        "staff_email":   email,
        "shift_code":    shift.get("shift_code") or shift.get("name") or "",
        "client_id":     shift.get("client_id"),
        "client_name":   shift.get("client_name"),
        "user_type":     shift.get("user_type"),
        "confirmed_by":  None,
        "confirmed_at":  now,
        "updated_at":    now,
    }

    # Upsert — update if same shift_id + staff_id already exists
    existing = await db["requested_confirm"].find_one(
        {"shift_id": shift_oid, "staff_id": user_oid}, {"_id": 1}
    )
    if existing:
        await db["requested_confirm"].update_one(
            {"_id": existing["_id"]},
            {"$set": {**doc}}
        )
        record_id = str(existing["_id"])
        action    = "updated"
    else:
        doc["created_at"] = now
        result    = await db["requested_confirm"].insert_one(doc)
        record_id = str(result.inserted_id)
        action    = "created"


    return {
        "success":      True,
        "action":       action,
        "message":      f"Confirmation call sent to {full_name}",
        "id":           record_id,
        "shift_id":     payload.shift_id,
        "staff_id":     payload.staff_id,
        "staff_name":   full_name,
        "staff_email":  email,
        "confirmed_by": None,
        "confirmed_at": now.isoformat(),
    }


# ── POST /shift-users/booking-confirmed-call ──────────────────────────────────

@router.post(
    "/booking-confirmed-call",
    summary="Save booking confirmed call record to booking_confirmed_call collection",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def booking_confirmed_call(request: Request, payload: ConfirmStaffRequest):
    """
    Body: { "shift_id": "<shift._id>", "staff_id": "<user._id>" }
    Upserts to booking_confirmed_call collection.
    """
    db = _get_db()

    shift_oid = _resolve_oid(payload.shift_id, "shift_id")
    user_oid  = _resolve_oid(payload.staff_id,  "staff_id")

    shift = await db["shifts"].find_one({"_id": shift_oid},
        {"_id": 1, "shift_code": 1, "name": 1, "date": 1,
         "start_time": 1, "end_time": 1, "client_id": 1, "client_name": 1,
         "user_type": 1, "shift_id": 1})
    if not shift:
        raise HTTPException(status_code=404, detail="Shift not found")

    user = await db["users"].find_one({"_id": user_oid},
        {"first_name": 1, "last_name": 1, "email": 1, "phone": 1,
         "xn_user_id": 1, "designation": 1, "rating": 1})
    if not user:
        raise HTTPException(status_code=404, detail="Staff not found")

    now       = datetime.now(timezone.utc)
    full_name = " ".join(filter(None, [user.get("first_name",""), user.get("last_name","")])).strip() or "—"
    email     = user.get("email") or ""

    doc = {
        "shift_id":      shift_oid,
        "staff_id":      user_oid,
        "xn_user_id":    user.get("xn_user_id"),
        "xn_shift_id":   shift.get("shift_id"),
        "staff_name":    full_name,
        "staff_email":   email,
        "staff_phone":   user.get("phone"),
        "shift_code":    shift.get("shift_code") or shift.get("name") or "",
        "client_id":     shift.get("client_id"),
        "client_name":   shift.get("client_name"),
        "user_type":     shift.get("user_type"),
        "call_status":   "pending",
        "confirmed_by":  "System",
        "confirmed_at":  now,
        "updated_at":    now,
    }

    # Upsert — update if same shift_id + staff_id already exists
    existing = await db["booking_confirmed_call"].find_one(
        {"shift_id": shift_oid, "staff_id": user_oid}, {"_id": 1}
    )
    if existing:
        await db["booking_confirmed_call"].update_one(
            {"_id": existing["_id"]},
            {"$set": {**doc}}
        )
        record_id = str(existing["_id"])
        action    = "updated"
    else:
        doc["created_at"] = now
        result    = await db["booking_confirmed_call"].insert_one(doc)
        record_id = str(result.inserted_id)
        action    = "created"

    return {
        "success":      True,
        "action":       action,
        "message":      f"Booking confirmed call saved for {full_name}",
        "id":           record_id,
        "shift_id":     payload.shift_id,
        "staff_id":     payload.staff_id,
        "staff_name":   full_name,
        "staff_email":  email,
        "confirmed_at": now.isoformat(),
    }


# ── Ignore ────────────────────────────────────────────────────────────────────

IGNORE_REASONS = [
    {"id": "actually_declined",        "title": "Actually Declined",             "description": "They said no, even if it sounded ambiguous"},
    {"id": "unclear_follow_up",        "title": "Unclear · needs follow-up",     "description": "Response was ambiguous; ops should call back"},
    {"id": "available_with_conditions","title": "Available but with conditions", "description": 'e.g. "yes if I can leave early"'},
    {"id": "not_suitable",             "title": "Not Suitable",                  "description": "Staff does not meet shift requirements"},
    {"id": "already_placed",           "title": "Already Placed",                "description": "Staff confirmed for another shift"},
]


@router.get(
    "/reasons/ignore",
    summary="Get list of ignore reasons",
    dependencies=[Depends(verify_api_key)],
)
async def get_ignore_reasons(request: Request):
    return {"success": True, "data": IGNORE_REASONS}


class IgnoreStaffRequest(BaseModel):
    shift_id: str   # shifts._id
    staff_id: str   # users._id  (matches requested_staff_list.staff_id)
    reason:   Optional[str] = None   # id from ignore-reasons
    notes:    Optional[str] = None


@router.post(
    "/ignore",
    summary="Ignore a requested staff member for a shift",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def ignore_staff(request: Request, payload: IgnoreStaffRequest):
    """
    Body: { "shift_id": "...", "staff_id": "...", "reason"?: "...", "notes"?: "..." }
    Sets ignored=1 on matching entry in shifts.requested_staff_list.
    Also saves to shift_ignored collection for audit.
    """
    db = _get_db()

    shift_oid = _resolve_oid(payload.shift_id, "shift_id")
    user_oid  = _resolve_oid(payload.staff_id,  "staff_id")

    shift = await db["shifts"].find_one({"_id": shift_oid}, {"_id": 1, "requested_staff_list": 1})
    if not shift:
        raise HTTPException(status_code=404, detail="Shift not found")

    # Resolve reason label
    reason_label = next(
        (r["title"] for r in IGNORE_REASONS if r["id"] == payload.reason), payload.reason
    ) if payload.reason else None

    now = datetime.now(timezone.utc)

    # Update the matching entry in requested_staff_list array
    result = await db["shifts"].update_one(
        {
            "_id": shift_oid,
            "requested_staff_list.staff_id": payload.staff_id,
        },
        {"$set": {
            "requested_staff_list.$.ignored":       1,
            "requested_staff_list.$.ignore_reason": payload.reason,
            "requested_staff_list.$.ignore_reason_text": reason_label,
            "requested_staff_list.$.ignore_notes":  payload.notes,
            "requested_staff_list.$.ignored_at":    now.isoformat(),
            "updated_at": now,
        }}
    )

    # Also try matching by xn_staff_id
    if result.modified_count == 0:
        result = await db["shifts"].update_one(
            {
                "_id": shift_oid,
                "requested_staff_list.xn_staff_id": payload.staff_id,
            },
            {"$set": {
                "requested_staff_list.$.ignored":            1,
                "requested_staff_list.$.ignore_reason":      payload.reason,
                "requested_staff_list.$.ignore_reason_text": reason_label,
                "requested_staff_list.$.ignore_notes":       payload.notes,
                "requested_staff_list.$.ignored_at":         now.isoformat(),
                "updated_at": now,
            }}
        )

    # Save to audit collection
    await db["shift_ignored"].insert_one({
        "shift_id":     shift_oid,
        "staff_id":     user_oid,
        "reason":       payload.reason,
        "reason_text":  reason_label,
        "notes":        payload.notes,
        "ignored_at":   now,
        "created_at":   now,
    })

    # Also update shifts_users so available_staff shows ignored=1 (all outreach rounds)
    await db["shifts_users"].update_many(
        {"shift_id": shift_oid, "user_id": user_oid},
        {"$set": {
            "ignored":       1,
            "ignore_reason": payload.reason,
            "ignore_notes":  payload.notes,
            "ignored_at":    now.isoformat(),
            "updated_at":    now.strftime("%Y-%m-%dT%H:%M:%S+00:00"),
        }}
    )

    # Also update shifts_pool record if exists
    await db["shifts_pool"].update_many(
        {"shift_id": shift_oid, "user_id": user_oid},
        {"$set": {"ignored": 1, "updated_at": now}}
    )

    return {
        "success":      True,
        "message":      "Staff ignored",
        "shift_id":     payload.shift_id,
        "staff_id":     payload.staff_id,
        "ignored":      1,
        "reason":       payload.reason,
        "reason_text":  reason_label,
        "notes":        payload.notes,
        "ignored_at":   now.isoformat(),
        "modified":     result.modified_count > 0,
    }


# ── POST /shift-users/ghost-booking ──────────────────────────────────────────

@router.post(
    "/ghost-booking",
    summary="Mark a shift as ghost booking and assign staff",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def ghost_booking(request: Request, payload: AssignStaffRequest):
    """
    Body: { "shift_id": "<shift._id>", "user_id": "<user._id>" }
    Calls upstream /ai/shifts/ghost-booking first, then updates collection.
    """
    db        = _get_db()
    shift_oid = _resolve_oid(payload.shift_id, "shift_id")
    user_oid  = _resolve_oid(payload.user_id,  "user_id")

    shift = await db["shifts"].find_one({"_id": shift_oid}, {"_id": 1, "shift_id": 1})
    if not shift:
        raise HTTPException(status_code=404, detail="Shift not found")

    user = await db["users"].find_one(
        {"_id": user_oid},
        {"first_name": 1, "last_name": 1, "email": 1, "designation": 1, "rating": 1, "xn_user_id": 1}
    )
    if not user:
        raise HTTPException(status_code=404, detail="User not found")

    xn_shift_id = shift.get("shift_id")
    xn_user_id  = user.get("xn_user_id")

    # ── Call upstream ghost-booking API ──────────────────────────────────────
    if not xn_shift_id or not xn_user_id:
        raise HTTPException(
            status_code=422,
            detail=f"Missing upstream IDs — shift_id={xn_shift_id} staff_id={xn_user_id}"
        )

    import httpx as _httpx
    upstream_url = f"{settings.SHIFT_URL.rstrip('/')}/ai/shifts/ghost-booking"
    upstream_headers = {
        "Api-Key":      settings.SHIFT_INTERNAL_API_KEY,
        "Content-Type": "application/json",
        "Accept":       "application/json",
    }
    logger.info(f"[ghost-booking] upstream={upstream_url} shift_id={xn_shift_id} staff_id={xn_user_id}")

    try:
        async with _httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.post(
                upstream_url,
                json={"shift_id": xn_shift_id, "staff_id": xn_user_id},
                headers=upstream_headers
            )
        try:
            upstream_body = resp.json()
        except Exception:
            upstream_body = {}
        logger.info(f"[ghost-booking] upstream status={resp.status_code} body={upstream_body}")

        if resp.status_code != 200 or not upstream_body.get("success"):
            msg = upstream_body.get("message") or f"Upstream failed (status {resp.status_code})"
            return {
                "success": False,
                "message": msg,
                "upstream_status": resp.status_code,
                "upstream_data": upstream_body.get("data"),
            }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"Upstream error: {str(e)}")

    full_name = " ".join(filter(None, [user.get("first_name",""), user.get("last_name","")])).strip() or "—"
    now       = datetime.now(timezone.utc)

    await db["shifts"].update_one(
        {"_id": shift_oid},
        {"$set": {
            "ghost_booking": True,
            "staff": {
                "id":   payload.user_id,
                "name": full_name,
            },
            "staff_email":    user.get("email", ""),
            "assigned_staff": full_name,
            "staff_id":       payload.user_id,
            "assigned_at":    now,
            "updated_at":     now,
        }}
    )

    # The user's schedule changed — drop every cached exclusion verdict
    await db["users"].update_one(
        {"_id": user_oid},
        {"$unset": {"exclusion_cache_by_shift": "",
                    "exclusion_cache": "", "exclusion_cache_at": ""}}
    )

    return {
        "success":       True,
        "message":       f"Ghost booking set for {full_name}",
        "shift_id":      payload.shift_id,
        "user_id":       payload.user_id,
        "ghost_booking": True,
        "staff": {
            "id":   payload.user_id,
            "name": full_name,
        },
        "assigned_at": now.isoformat(),
    }


# ── POST /shift-users/decline ─────────────────────────────────────────────────

DECLINE_REASONS = [
    {"id": "not_available",  "title": "Not Available",  "description": "Staff confirmed they cannot take the shift"},
    {"id": "no_response",    "title": "No Response",    "description": "Staff did not respond after multiple attempts"},
    {"id": "already_booked", "title": "Already Booked", "description": "Staff is already placed on another shift"},
    {"id": "not_suitable",   "title": "Not Suitable",   "description": "Staff does not meet the shift requirements"},
    {"id": "withdrew",       "title": "Withdrew",       "description": "Staff initially accepted but later withdrew"},
]


@router.get(
    "/reasons/decline",
    summary="Get list of decline reasons",
    dependencies=[Depends(verify_api_key)],
)
async def get_decline_reasons(request: Request):
    return {"success": True, "data": DECLINE_REASONS}


class DeclineStaffRequest(BaseModel):
    shift_id: str
    staff_id: str
    reason:   Optional[str] = None
    notes:    Optional[str] = None


@router.post(
    "/decline",
    summary="Decline a requested staff member for a shift",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("30/minute")
async def decline_staff(request: Request, payload: DeclineStaffRequest):
    db        = _get_db()
    shift_oid = _resolve_oid(payload.shift_id, "shift_id")
    user_oid  = _resolve_oid(payload.staff_id,  "staff_id")

    shift = await db["shifts"].find_one({"_id": shift_oid}, {"_id": 1})
    if not shift:
        raise HTTPException(status_code=404, detail="Shift not found")

    reason_label = next(
        (r["title"] for r in DECLINE_REASONS if r["id"] == payload.reason), payload.reason
    ) if payload.reason else None

    now = datetime.now(timezone.utc)
    update_set = {
        "requested_staff_list.$.declined":            1,
        "requested_staff_list.$.decline_reason":      payload.reason,
        "requested_staff_list.$.decline_reason_text": reason_label,
        "requested_staff_list.$.decline_notes":       payload.notes,
        "requested_staff_list.$.declined_at":         now.isoformat(),
        "updated_at": now,
    }

    result = await db["shifts"].update_one(
        {"_id": shift_oid, "requested_staff_list.staff_id": payload.staff_id},
        {"$set": update_set}
    )
    if result.modified_count == 0:
        result = await db["shifts"].update_one(
            {"_id": shift_oid, "requested_staff_list.xn_staff_id": payload.staff_id},
            {"$set": update_set}
        )

    await db["shift_declined"].insert_one({
        "shift_id":    shift_oid,
        "staff_id":    user_oid,
        "reason":      payload.reason,
        "reason_text": reason_label,
        "notes":       payload.notes,
        "declined_at": now,
        "created_at":  now,
    })

    return {
        "success":     True,
        "message":     "Staff declined",
        "shift_id":    payload.shift_id,
        "staff_id":    payload.staff_id,
        "declined":    1,
        "reason":      payload.reason,
        "reason_text": reason_label,
        "notes":       payload.notes,
        "declined_at": now.isoformat(),
        "modified":    result.modified_count > 0,
    }