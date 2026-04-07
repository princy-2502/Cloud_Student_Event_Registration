"""
FESTIVO — GCP Cloud Run Backend
═════════════════════════════════
FastAPI app deployed on Cloud Run (serverless).

Services used:
  • Firestore   — stores all event registrations
  • Pub/Sub     — publishes "new_registration" events for future integrations
                  (email confirmations, analytics, CRM, etc.)

Deploy:
    gcloud run deploy festivo-api \
        --source . \
        --region us-central1 \
        --allow-unauthenticated \
        --set-env-vars GCP_PROJECT_ID=your-project-id
"""

import os, re, json, uuid
from datetime import datetime, timezone

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from google.cloud import firestore, pubsub_v1
from pydantic import BaseModel, EmailStr, validator

# ── App setup ─────────────────────────────────────────────────────
app = FastAPI(title="FESTIVO API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],          # Replace with your Firebase Hosting domain in prod
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization"],
)

# ── GCP clients (reused across requests — Cloud Run keeps them warm) ──
PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "your-project-id")
TOPIC_ID   = "new-registration"

db        = firestore.Client(project=PROJECT_ID)
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)


# ── Pydantic schema ─────────────────────────────────────────────────
class RegistrationRequest(BaseModel):
    name:            str
    email:           str
    roll_number:     str
    year:            str
    phone:           str
    department:      str = ""
    event_id:        str
    event_title:     str
    event_category:  str

    @validator('name')
    def name_valid(cls, v):
        v = v.strip()
        if len(v) < 2:
            raise ValueError('Name must be at least 2 characters')
        return v

    @validator('email')
    def email_valid(cls, v):
        v = v.strip().lower()
        if not re.match(r'^[^\s@]+@[^\s@]+\.[^\s@]+$', v):
            raise ValueError('Invalid email address')
        return v

    @validator('roll_number')
    def roll_valid(cls, v):
        v = v.strip().upper()
        if not v:
            raise ValueError('Roll number is required')
        return v

    @validator('phone')
    def phone_valid(cls, v):
        digits = re.sub(r'\D', '', v)
        if len(digits) < 7:
            raise ValueError('Invalid phone number')
        return v.strip()


# ── Health check ────────────────────────────────────────────────────
@app.get("/health")
def health():
    return {"status": "ok", "service": "festivo-api"}


# ── Register for an event ───────────────────────────────────────────
@app.post("/api/register")
async def register(payload: RegistrationRequest):
    """
    Register a student for an event.
    1. Check for duplicate (same email + event).
    2. Write to Firestore.
    3. Publish to Pub/Sub for loose-coupled downstream services.
    """

    # 1. Duplicate check (same email + same event)
    existing = (
        db.collection("registrations")
        .where("email", "==", payload.email)
        .where("event_id", "==", payload.event_id)
        .limit(1)
        .get()
    )
    if existing:
        return JSONResponse(
            {"error": "You're already registered for this event."},
            status_code=409
        )

    # 2. Build document
    reg_id    = "FV-" + uuid.uuid4().hex[:8].upper()
    timestamp = datetime.now(timezone.utc).isoformat()

    doc = {
        "registration_id":  reg_id,
        "name":             payload.name,
        "email":            payload.email,
        "roll_number":      payload.roll_number,
        "year":             payload.year,
        "phone":            payload.phone,
        "department":       payload.department,
        "event_id":         payload.event_id,
        "event_title":      payload.event_title,
        "event_category":   payload.event_category,
        "registered_at":    timestamp,
        "status":           "confirmed",
    }

    # 3. Write to Firestore
    db.collection("registrations").document(reg_id).set(doc)

    # 4. Publish event to Pub/Sub (fire-and-forget)
    try:
        message_body = json.dumps({
            "event":      "new_registration",
            "version":    "1.0",
            **doc
        }).encode("utf-8")

        # Pub/Sub message attributes for filtering by subscribers
        publisher.publish(
            topic_path,
            message_body,
            event_category=payload.event_category,
            event_id=payload.event_id,
        )
    except Exception as pub_err:
        # Registration already succeeded — don't fail the user
        print(f"[WARN] Pub/Sub publish failed: {pub_err}")

    return JSONResponse(
        {
            "message":         f"Welcome, {payload.name}! You're registered.",
            "registration_id": reg_id,
            "event":           payload.event_title,
            "registered_at":   timestamp,
        },
        status_code=201
    )


# ── List registrations for an event (admin) ─────────────────────────
@app.get("/api/registrations/{event_id}")
def get_event_registrations(event_id: str):
    """Admin: fetch all registrations for a specific event."""
    docs = (
        db.collection("registrations")
        .where("event_id", "==", event_id)
        .order_by("registered_at", direction=firestore.Query.DESCENDING)
        .stream()
    )
    return JSONResponse([d.to_dict() for d in docs])


# ── Get a single registration ────────────────────────────────────────
@app.get("/api/registration/{reg_id}")
def get_registration(reg_id: str):
    doc = db.collection("registrations").document(reg_id).get()
    if not doc.exists:
        raise HTTPException(status_code=404, detail="Registration not found")
    return JSONResponse(doc.to_dict())


# ── Validation error handler ────────────────────────────────────────
from fastapi.exceptions import RequestValidationError

@app.exception_handler(RequestValidationError)
async def validation_handler(request, exc):
    errors = exc.errors()
    msg = errors[0]["msg"] if errors else "Validation error"
    return JSONResponse({"error": msg}, status_code=400)
