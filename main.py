import base64
import hashlib
import json
import os
from datetime import datetime, timezone
from typing import Any, Optional

import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from pymongo import MongoClient, ReturnDocument
from pymongo.errors import DuplicateKeyError

MONGODB_URI = os.getenv("MONGODB_URI", "")
MONGODB_DB = os.getenv("MONGODB_DB", "shop_inventory")
SHOP_API_TOKEN = os.getenv("SHOP_API_TOKEN", "")

DARAJA_ENV = os.getenv("DARAJA_ENV", "sandbox")
DARAJA_KEY = os.getenv("DARAJA_KEY", "")
DARAJA_SECRET = os.getenv("DARAJA_SECRET", "")
DARAJA_PASSKEY = os.getenv("DARAJA_PASSKEY", "")
SHORTCODE = os.getenv("SHORTCODE", "174379")
CALLBACK_URL = os.getenv("CALLBACK_URL", "")

AIRTEL_ENV = os.getenv("AIRTEL_ENV", "sandbox")
AIRTEL_CLIENT_ID = os.getenv("AIRTEL_CLIENT_ID", "")
AIRTEL_CLIENT_SECRET = os.getenv("AIRTEL_CLIENT_SECRET", "")

SAFARICOM_PREFIXES = ("25470", "25471", "25472", "25474", "25475", "25476", "25479", "25411")
AIRTEL_PREFIXES = ("25473", "25478", "25410")

app = FastAPI(title="Shop Inventory POS Backend")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

client: Optional[MongoClient] = None


def get_db():
    global client
    if not MONGODB_URI:
        raise HTTPException(status_code=500, detail="MONGODB_URI is not configured")
    if client is None:
        client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=8000)
    return client[MONGODB_DB]


def require_shop_token(x_shop_token: Optional[str]) -> None:
    if SHOP_API_TOKEN and x_shop_token != SHOP_API_TOKEN:
        raise HTTPException(status_code=401, detail="Invalid or missing X-Shop-Token")


def normalize_kenya_phone(raw: str) -> str:
    digits = "".join(ch for ch in raw.strip() if ch.isdigit())
    if digits.startswith("0") and len(digits) == 10:
        return "254" + digits[1:]
    if digits.startswith("254") and len(digits) == 12:
        return digits
    return digits


def detect_rail(phone_254: str) -> str:
    if phone_254.startswith(SAFARICOM_PREFIXES):
        return "SAFARICOM_STK"
    if phone_254.startswith(AIRTEL_PREFIXES):
        return "AIRTEL_PUSH"
    return "MANUAL_BANK_OR_PORTED"


@app.on_event("startup")
def on_startup() -> None:
    if not MONGODB_URI:
        return
    db = get_db()
    db.products.create_index("barcode", unique=True)
    db.sales.create_index("idempotency_key", unique=True)
    db.stk_requests.create_index("checkout_request_id", unique=True, sparse=True)
    db.prompt_requests.create_index("request_id", unique=True)
    db.gateway_events.create_index("event_fingerprint", unique=True)

    defaults = [
        ("6161100100123", "Brookside Dairy Milk 500ml", 70.0),
        ("6161100200456", "Supa Loaf Bread 400g", 65.0),
        ("6161100300789", "Pembe Maize Meal 2kg", 185.0),
        ("6161100400321", "Kabras Sugar 1kg", 170.0),
        ("6161100500654", "Fresh Fri Cooking Oil 1L", 340.0),
        ("6161100600987", "Ketepa Pride Tea Bags 100s", 245.0),
    ]
    now = datetime.now(timezone.utc).isoformat()
    for barcode, name, price in defaults:
        db.products.update_one(
            {"barcode": barcode},
            {"$setOnInsert": {"barcode": barcode, "name": name, "price": price, "updated_at": now}},
            upsert=True,
        )


class SaleIn(BaseModel):
    id: str
    idempotencyKey: str
    timestamp: str
    total: float
    method: str
    status: str
    reference: Optional[str] = None
    items: list[dict[str, Any]]


class SyncSalesRequest(BaseModel):
    sales: list[SaleIn]


class ProductUpsert(BaseModel):
    barcode: str
    name: str
    price: float


class StkRequest(BaseModel):
    phone: str
    amount: int
    account_ref: str = "SHOP-POS"
    sale_idempotency_key: Optional[str] = None


class PromptRequest(BaseModel):
    target: str
    amount: int
    account_ref: str = "SHOP-POS"
    sale_idempotency_key: Optional[str] = None
    force_rail: Optional[str] = None


@app.get("/health")
def health() -> dict[str, str]:
    db = get_db()
    db.command("ping")
    return {"status": "ok", "db": "mongodb"}


@app.get("/api/catalog")
def get_catalog(x_shop_token: Optional[str] = Header(default=None)) -> list[dict[str, Any]]:
    require_shop_token(x_shop_token)
    db = get_db()
    docs = db.products.find({}, {"_id": 0}).sort("name", 1)
    return [
        {
            "barcode": d["barcode"],
            "name": d["name"],
            "price": d["price"],
            "updatedAt": d.get("updated_at"),
        }
        for d in docs
    ]


@app.put("/api/catalog")
def upsert_product(
    item: ProductUpsert,
    x_shop_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    require_shop_token(x_shop_token)
    if item.price <= 0:
        raise HTTPException(status_code=400, detail="Price must be positive")
    db = get_db()
    now = datetime.now(timezone.utc).isoformat()
    doc = db.products.find_one_and_update(
        {"barcode": item.barcode.strip()},
        {"$set": {"name": item.name.strip(), "price": float(item.price), "updated_at": now}},
        upsert=True,
        return_document=ReturnDocument.AFTER,
        projection={"_id": 0},
    )
    return doc


@app.post("/api/sync/sales")
def sync_sales(
    payload: SyncSalesRequest,
    x_device_id: str = Header(default="unknown"),
    x_shop_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    require_shop_token(x_shop_token)
    db = get_db()
    now = datetime.now(timezone.utc).isoformat()
    inserted = 0
    deduplicated = 0

    for s in payload.sales:
        ref_norm = s.reference.strip().upper() if s.reference else None
        matched_status = s.status
        if ref_norm:
            hit = db.gateway_events.find_one({"mpesa_receipt": ref_norm, "result_code": 0})
            if hit:
                matched_status = "CONFIRMED_SERVER"

        doc = {
            "idempotency_key": s.idempotencyKey,
            "sale_id": s.id,
            "device_id": x_device_id,
            "timestamp": s.timestamp,
            "total": float(s.total),
            "method": s.method,
            "status": matched_status,
            "reference": ref_norm,
            "items": s.items,
            "created_at": now,
        }
        try:
            db.sales.insert_one(doc)
            inserted += 1
        except DuplicateKeyError:
            deduplicated += 1

    return {"status": "ok", "inserted": inserted, "deduplicated": deduplicated}


async def daraja_token() -> str:
    if not DARAJA_KEY or not DARAJA_SECRET:
        raise HTTPException(status_code=500, detail="Daraja credentials not configured")
    base = "https://sandbox.safaricom.co.ke" if DARAJA_ENV == "sandbox" else "https://api.safaricom.co.ke"
    async with httpx.AsyncClient(timeout=15) as client_http:
        res = await client_http.get(
            f"{base}/oauth/v1/generate?grant_type=client_credentials",
            auth=(DARAJA_KEY, DARAJA_SECRET),
        )
        res.raise_for_status()
        return res.json()["access_token"]


async def _send_daraja_stk(phone: str, amount: int, account_ref: str, sale_key: Optional[str]) -> dict[str, Any]:
    if not CALLBACK_URL:
        raise HTTPException(status_code=500, detail="CALLBACK_URL is not configured")
    token = await daraja_token()
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    password = base64.b64encode(f"{SHORTCODE}{DARAJA_PASSKEY}{ts}".encode()).decode()
    base = "https://sandbox.safaricom.co.ke" if DARAJA_ENV == "sandbox" else "https://api.safaricom.co.ke"

    body = {
        "BusinessShortCode": SHORTCODE,
        "Password": password,
        "Timestamp": ts,
        "TransactionType": "CustomerPayBillOnline",
        "Amount": int(amount),
        "PartyA": phone,
        "PartyB": SHORTCODE,
        "PhoneNumber": phone,
        "CallBackURL": CALLBACK_URL,
        "AccountReference": account_ref,
        "TransactionDesc": "Shop POS Checkout",
    }

    async with httpx.AsyncClient(timeout=20) as client_http:
        res = await client_http.post(
            f"{base}/mpesa/stkpush/v1/processrequest",
            json=body,
            headers={"Authorization": f"Bearer {token}"},
        )
        res.raise_for_status()
        data = res.json()

    checkout_id = data.get("CheckoutRequestID")
    if checkout_id:
        db = get_db()
        db.stk_requests.update_one(
            {"checkout_request_id": checkout_id},
            {
                "$setOnInsert": {
                    "checkout_request_id": checkout_id,
                    "sale_idempotency_key": sale_key,
                    "phone": phone,
                    "amount": int(amount),
                    "status": "PENDING",
                    "created_at": datetime.now(timezone.utc).isoformat(),
                }
            },
            upsert=True,
        )
    return data


async def _send_airtel_push(phone: str, amount: int, ref_id: str) -> dict[str, Any]:
    if not AIRTEL_CLIENT_ID or not AIRTEL_CLIENT_SECRET:
        raise HTTPException(
            status_code=501,
            detail="Airtel Money credentials not configured; use MANUAL_REF fallback or bank rail",
        )
    base = "https://openapiuat.airtel.africa" if AIRTEL_ENV == "sandbox" else "https://openapi.airtel.africa"
    async with httpx.AsyncClient(timeout=20) as client_http:
        tok = await client_http.post(
            f"{base}/auth/oauth2/token",
            json={
                "client_id": AIRTEL_CLIENT_ID,
                "client_secret": AIRTEL_CLIENT_SECRET,
                "grant_type": "client_credentials",
            },
        )
        tok.raise_for_status()
        access_token = tok.json()["access_token"]
        local_phone = phone[3:] if phone.startswith("254") else phone
        res = await client_http.post(
            f"{base}/merchant/v1/payments/",
            headers={
                "Authorization": f"Bearer {access_token}",
                "X-Country": "KE",
                "X-Currency": "KES",
            },
            json={
                "reference": ref_id,
                "subscriber": {"country": "KE", "currency": "KES", "msisdn": local_phone},
                "transaction": {"amount": int(amount), "country": "KE", "currency": "KES", "id": ref_id},
            },
        )
        res.raise_for_status()
        return res.json()


@app.post("/api/payments/stk/initiate")
async def initiate_stk(
    req: StkRequest,
    x_shop_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    require_shop_token(x_shop_token)
    phone = normalize_kenya_phone(req.phone)
    return await _send_daraja_stk(phone, req.amount, req.account_ref, req.sale_idempotency_key)


@app.post("/api/payments/prompt/initiate")
async def initiate_prompt(
    req: PromptRequest,
    x_shop_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    require_shop_token(x_shop_token)
    if req.amount <= 0:
        raise HTTPException(status_code=400, detail="Amount must be positive")

    phone = normalize_kenya_phone(req.target)
    rail = req.force_rail or (detect_rail(phone) if len(phone) == 12 else "MANUAL_BANK_OR_PORTED")
    request_id = hashlib.sha256(
        f"{req.sale_idempotency_key or req.account_ref}:{phone}:{req.amount}:{datetime.now(timezone.utc).isoformat()}".encode()
    ).hexdigest()[:24]

    db = get_db()
    now = datetime.now(timezone.utc).isoformat()

    if rail == "SAFARICOM_STK":
        gateway_resp = await _send_daraja_stk(phone, req.amount, req.account_ref, req.sale_idempotency_key)
        provider_ref = gateway_resp.get("CheckoutRequestID")
        status = "PENDING_WINDOW_90S"
    elif rail == "AIRTEL_PUSH":
        gateway_resp = await _send_airtel_push(phone, req.amount, request_id)
        provider_ref = gateway_resp.get("data", {}).get("transaction", {}).get("id", request_id)
        status = "PENDING_WINDOW_90S"
    else:
        gateway_resp = {"reason": "Non-STK bank/PesaLink/ported number; capture reference manually"}
        provider_ref = None
        status = "MANUAL_REF_REQUIRED"

    doc = {
        "request_id": request_id,
        "rail": rail,
        "target": req.target.strip(),
        "normalized_phone": phone if len(phone) == 12 else None,
        "amount": int(req.amount),
        "sale_idempotency_key": req.sale_idempotency_key,
        "provider_ref": provider_ref,
        "status": status,
        "created_at": now,
    }
    try:
        db.prompt_requests.insert_one(doc)
    except DuplicateKeyError:
        pass

    return {
        "request_id": request_id,
        "rail": rail,
        "provider_ref": provider_ref,
        "status": status,
        "window_seconds": 90,
        "gateway": gateway_resp,
    }


@app.get("/api/payments/stk/{checkout_request_id}")
def get_stk_status(
    checkout_request_id: str,
    x_shop_token: Optional[str] = Header(default=None),
) -> dict[str, Any]:
    require_shop_token(x_shop_token)
    db = get_db()
    doc = db.stk_requests.find_one({"checkout_request_id": checkout_request_id}, {"_id": 0})
    if not doc:
        raise HTTPException(status_code=404, detail="CheckoutRequestID not found")
    return doc


@app.post("/api/webhooks/mpesa")
def mpesa_webhook(payload: dict[str, Any]) -> dict[str, Any]:
    stk = payload.get("Body", {}).get("stkCallback", {})
    checkout_id = stk.get("CheckoutRequestID")
    result_code = stk.get("ResultCode")
    receipt = None

    for item in stk.get("CallbackMetadata", {}).get("Item", []):
        if item.get("Name") == "MpesaReceiptNumber":
            receipt = str(item.get("Value", "")).strip().upper()

    raw_str = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(raw_str.encode("utf-8")).hexdigest()
    fingerprint = f"{checkout_id or 'none'}:{result_code}:{receipt or 'none'}:{digest[:16]}"

    db = get_db()
    now = datetime.now(timezone.utc).isoformat()
    try:
        db.gateway_events.insert_one(
            {
                "event_fingerprint": fingerprint,
                "checkout_request_id": checkout_id,
                "result_code": result_code,
                "mpesa_receipt": receipt,
                "raw_payload_json": raw_str,
                "received_at": now,
            }
        )
    except DuplicateKeyError:
        return {"ResultCode": 0, "ResultDesc": "Duplicate ignored"}

    if checkout_id:
        stk_doc = db.stk_requests.find_one_and_update(
            {"checkout_request_id": checkout_id},
            {
                "$set": {
                    "status": "CONFIRMED" if result_code == 0 else "FAILED",
                    "result_code": result_code,
                    "mpesa_receipt": receipt,
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER,
        )
        db.prompt_requests.update_one(
            {"provider_ref": checkout_id},
            {
                "$set": {
                    "status": "CONFIRMED" if result_code == 0 else "FAILED",
                    "mpesa_receipt": receipt,
                    "updated_at": now,
                }
            },
        )
        if result_code == 0 and stk_doc and stk_doc.get("sale_idempotency_key"):
            db.sales.update_one(
                {"idempotency_key": stk_doc["sale_idempotency_key"]},
                {"$set": {"status": "CONFIRMED_SERVER", "reference": receipt}},
            )

    if result_code == 0 and receipt:
        db.sales.update_many(
            {"reference": receipt},
            {"$set": {"status": "CONFIRMED_SERVER"}},
        )

    return {"ResultCode": 0, "ResultDesc": "Accepted"}
