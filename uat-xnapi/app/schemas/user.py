from datetime import datetime
from typing import Literal, Optional

from pydantic import BaseModel, EmailStr, Field


# ── Auth ──────────────────────────────────────────────────────────────────────

class LoginRequest(BaseModel):
    email: Optional[str] = None
    password: str


class Token(BaseModel):
    access_token: str
    token_type: str = "bearer"


# ── User ──────────────────────────────────────────────────────────────────────

class UserUpdate(BaseModel):
    xn_user_id:          Optional[str]  = Field(None, description="XpressHealth portal user ID")
    designation:         Optional[str]  = Field(None, description="User job designation/role")
    consumed_hours:      Optional[str]  = None
    work_permit_exemption: Optional[bool] = None


class UserStatusUpdate(BaseModel):
    status: Literal["Enabled", "Disabled"] = Field(
        ..., description="New account status: Enabled or Disabled")


class UserResponse(BaseModel):
    id: str
    email: Optional[str] = None
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    full_name: Optional[str] = None
    phone: Optional[str] = None
    is_admin: bool = False
    status: Optional[str] = None
    xn_user_id: Optional[str] = None
    designation: Optional[str] = None
    created_at: Optional[datetime] = None
    tags: Optional[list] = []
    source: Optional[str] = None

    model_config = {"from_attributes": True}


class UserListResponse(BaseModel):
    total: int
    users: list[UserResponse]


# ── Application (login-enabled) users ─────────────────────────────────────────

class AppUserResponse(BaseModel):
    """A user who holds credentials for this application."""
    id: str
    email: Optional[str] = None
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    full_name: Optional[str] = None
    phone: Optional[str] = None
    is_admin: bool = False
    status: Optional[str] = None
    designation: Optional[str] = None
    source: Optional[str] = None
    xn_user_id: Optional[str] = None
    login_enabled: bool = False
    created_at: Optional[datetime] = None

    model_config = {"from_attributes": True}


class AppUserListResponse(BaseModel):
    total: int
    users: list[AppUserResponse]


class UserSourcesResponse(BaseModel):
    sources: list[str]
