import logging
from datetime import datetime, timezone
from typing import Optional

from bson import ObjectId
from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel
from slowapi import Limiter
from slowapi.util import get_remote_address

from app.core.config import settings
from app.core.security import verify_api_key

logger = logging.getLogger(__name__)
limiter = Limiter(key_func=get_remote_address)
router  = APIRouter(prefix="/webhook", tags=["Webhook Monitor"])


def _get_db():
    from app.db.database import _client
    return _client[settings.MONGODB_DB]


class WebhookListRequest(BaseModel):
    page:     int = 1
    per_page: int = 20


@router.post(
    "/document-uploaded",
    summary="List uploaded_documents with user details from users.xn_user_id",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def list_document_uploaded(request: Request, payload: WebhookListRequest):
    db   = _get_db()
    skip = (payload.page - 1) * payload.per_page

    total = await db["uploaded_documents"].count_documents({})
    docs  = await db["uploaded_documents"].find({}) \
        .sort("uploaded_at", -1) \
        .skip(skip).limit(payload.per_page) \
        .to_list(length=payload.per_page)

    # Batch user lookup by xn_user_id
    user_ids = list({str(d.get("user_id", "")) for d in docs if d.get("user_id")})
    user_map: dict = {}
    if user_ids:
        async for u in db["users"].find(
            {"xn_user_id": {"$in": user_ids}},
            {"xn_user_id": 1, "first_name": 1, "last_name": 1, "email": 1, "phone": 1}
        ):
            user_map[str(u.get("xn_user_id", ""))] = u

    # AI validation results live in documents_new, keyed by the LOCAL users._id
    # (not xn_user_id) + document_id.
    from bson import ObjectId
    local_ids = [u["_id"] for u in user_map.values()]
    doc_ids   = list({str(d.get("document_id", "")) for d in docs if d.get("document_id")})
    doc_id_variants: list = list(doc_ids)
    doc_id_variants += [ObjectId(x) for x in doc_ids if ObjectId.is_valid(x)]
    ai_map: dict = {}
    if local_ids and doc_ids:
        async for a in db["documents_new"].find(
            {"user_id": {"$in": local_ids}, "document_id": {"$in": doc_id_variants}},
            {"user_id": 1, "document_id": 1, "ai_status": 1, "ai_reason": 1,
             "ai_attempted": 1, "level": 1, "document_type_name": 1},
        ):
            ai_map[(str(a["user_id"]), str(a.get("document_id")))] = a

    def _fmt(dt):
        return dt.isoformat() if dt and hasattr(dt, "isoformat") else str(dt) if dt else None

    results = []
    for d in docs:
        uid = str(d.get("user_id", ""))
        u   = user_map.get(uid)  # may be None — leave blank if not found
        did = str(d.get("document_id", ""))
        ai  = ai_map.get((str(u["_id"]), did)) if u else None

        results.append({
            "id":          str(d["_id"]),
            "user_id":     uid,
            "document_id": did,
            "uploaded_at": _fmt(d.get("uploaded_at")),
            "status":      d.get("status", "uploaded"),
            # User details — None if not found in users collection
            "name":        " ".join(filter(None, [u.get("first_name",""), u.get("last_name","")])).strip() if u else None,
            "email":       u.get("email") if u else None,
            "phone":       u.get("phone") if u else None,
            # AI validation (documents_new) — None if the document was never AI-checked
            "ai_attempted":       bool(ai.get("ai_attempted")) if ai else False,
            "ai_status":          ai.get("ai_status") if ai else None,
            "ai_reason":          ai.get("ai_reason") if ai else None,
            "document_type_name": ai.get("document_type_name") if ai else None,
            "level":              ai.get("level") if ai else None,
        })

    return {
        "success":  True,
        "total":    total,
        "page":     payload.page,
        "per_page": payload.per_page,
        "data":     results,
    }


@router.post(
    "/shift-updated",
    summary="List shift_updated webhook records",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def list_shift_updated(request: Request, payload: WebhookListRequest):
    db   = _get_db()
    skip = (payload.page - 1) * payload.per_page
    total = await db["shift_updated"].count_documents({})
    docs  = await db["shift_updated"].find({}) \
        .sort("uploaded_at", -1) \
        .skip(skip).limit(payload.per_page) \
        .to_list(length=payload.per_page)

    results = []
    for d in docs:
        # Parse shift data from sync_api_response
        shift_data = {}
        raw = d.get("sync_api_response", "")
        try:
            import json
            parsed = json.loads(raw) if isinstance(raw, str) else raw
            shift_data = parsed.get("data") or {}
        except Exception:
            pass

        def _fmt(dt):
            return dt.isoformat() if dt and hasattr(dt, "isoformat") else str(dt) if dt else None

        results.append({
            "id":               str(d["_id"]),
            "shift_id":         str(d.get("shift_id", "")),
            "shift_code":       shift_data.get("shift_code") or "",
            "client":           shift_data.get("client") or "",
            "date":             shift_data.get("date") or "",
            "start_time":       shift_data.get("start_time") or "",
            "end_time":         shift_data.get("end_time") or "",
            "user_type":        shift_data.get("user_type") or "",
            "status":           d.get("status"),
            "country":          d.get("country"),
            "sync_api_status":  d.get("sync_api_status"),
            "sync_api_response": raw,
            "uploaded_at":      _fmt(d.get("uploaded_at")),
        })

    return {
        "success":  True,
        "total":    total,
        "page":     payload.page,
        "per_page": payload.per_page,
        "data":     results,
    }


@router.post(
    "/staff-updated",
    summary="List staff_updated webhook records with parsed staff data",
    dependencies=[Depends(verify_api_key)],
)
@limiter.limit("60/minute")
async def list_staff_updated(request: Request, payload: WebhookListRequest):
    db   = _get_db()
    skip = (payload.page - 1) * payload.per_page
    total = await db["staff_updated"].count_documents({})
    docs  = await db["staff_updated"].find({}) \
        .sort("uploaded_at", -1) \
        .skip(skip).limit(payload.per_page) \
        .to_list(length=payload.per_page)

    results = []
    for d in docs:
        import json
        raw  = d.get("staff_api_response", "")
        parsed = {}
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except Exception:
            pass

        staff = parsed.get("data") or {}
        sync  = parsed.get("sync") or {}

        def _fmt(dt):
            return dt.isoformat() if dt and hasattr(dt, "isoformat") else str(dt) if dt else None

        results.append({
            "id":                  str(d["_id"]),
            "user_id":             str(d.get("user_id", "")),
            "uploaded_at":         _fmt(d.get("uploaded_at")),
            "country":             d.get("country"),
            "status":              d.get("status"),
            "staff_api_status":    d.get("staff_api_status"),
            "staff_api_response":  raw,
            # Staff fields from response
            "name":                f"{staff.get('first_name','')} {staff.get('last_name','')}".strip() or None,
            "email":               staff.get("email"),
            "user_type":           staff.get("user_type"),
            "status_label":        staff.get("status"),
            "recruitment_status":  staff.get("recruitment_status"),
            "phone":               staff.get("phone_number"),
            "sync_action":         sync.get("action"),
            "fields_updated":      sync.get("fields_updated") or [],
        })

    return {
        "success":  True,
        "total":    total,
        "page":     payload.page,
        "per_page": payload.per_page,
        "data":     results,
    }


# ── GET /webhook/client-updated ───────────────────────────────────────────────

@router.get(
    "/client-updated",
    summary="List client_updated webhook records",
    dependencies=[Depends(verify_api_key)],
)
async def list_client_updated(
    request: Request,
    page: int = 1,
    per_page: int = 20,
):
    from app.db.database import _client as _mc
    db    = _mc[settings.MONGODB_DB]
    skip  = (page - 1) * per_page
    total = await db["client_updated"].count_documents({})
    docs  = await db["client_updated"].find({}).sort("uploaded_at", -1).skip(skip).limit(per_page).to_list(per_page)

    results = []
    for d in docs:
        client_id = str(d.get("client_id", ""))
        client    = await db["clients"].find_one({"xn_client_id": client_id}, {"name": 1, "address": 1, "county": 1, "client_type": 1, "xn_client_id": 1})
        results.append({
            "id":                 str(d["_id"]),
            "client_id":          client_id,
            "uploaded_at":        d["uploaded_at"].isoformat() if d.get("uploaded_at") and hasattr(d["uploaded_at"], "isoformat") else None,
            "country":            d.get("country"),
            "status":             d.get("status"),
            "sync_api_status":    d.get("sync_api_status"),
            "sync_api_response":  d.get("sync_api_response"),
            "client":             {
                "name":       client.get("name")       if client else None,
                "address":    client.get("address")    if client else None,
                "county":     client.get("county")     if client else None,
                "client_type": client.get("client_type") if client else None,
            } if client else None,
        })

    return {"success": True, "total": total, "page": page, "per_page": per_page, "data": results}
