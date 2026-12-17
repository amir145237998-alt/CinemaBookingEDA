import os
import io
import json
import uuid
import base64
import threading
from datetime import datetime
from decimal import Decimal

import qrcode
import psycopg2

from psycopg2.extras import RealDictCursor
from psycopg2 import IntegrityError

from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel, Field

from confluent_kafka import Producer, Consumer


app = FastAPI(
    title="Cinema Booking Service",
    description="Microservice for cinema ticket reservations",
    version="2.0.0"
)


DB_CONFIG = {
    "host": os.getenv("BOOKING_DB_HOST", "127.0.0.1"),
    "port": int(os.getenv("BOOKING_DB_PORT", "5543")),
    "database": os.getenv("BOOKING_DB_NAME", "booking_db"),
    "user": os.getenv("BOOKING_DB_USER", "cinema"),
    "password": os.getenv("BOOKING_DB_PASSWORD", "cinema123")
}

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092"
    )
}

TICKET_BASE_URL = os.getenv(
    "TICKET_BASE_URL",
    "http://127.0.0.1:8001"
)


producer = Producer(KAFKA_CONFIG)


def get_db():
    return psycopg2.connect(**DB_CONFIG)


def init_db():
    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS bookings (
                        id SERIAL PRIMARY KEY,
                        user_id INTEGER NOT NULL,
                        movie_name VARCHAR(150) NOT NULL,
                        seat_number VARCHAR(20) NOT NULL,
                        status VARCHAR(30) DEFAULT 'CREATED',
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                        passenger_name VARCHAR(150),
                        departure_city VARCHAR(150),
                        destination_city VARCHAR(150),
                        cinema_name VARCHAR(150)
                            NOT NULL DEFAULT 'Kinopark',
                        hall_number INTEGER
                            NOT NULL DEFAULT 1,
                        show_date DATE
                            NOT NULL DEFAULT CURRENT_DATE,
                        show_time TIME
                            NOT NULL DEFAULT '19:30',
                        price NUMERIC(10,2)
                            NOT NULL DEFAULT 2500.00
                    )
                """)

                cur.execute("""
                    ALTER TABLE bookings
                    ADD COLUMN IF NOT EXISTS cinema_name
                    VARCHAR(150) NOT NULL DEFAULT 'Kinopark'
                """)

                cur.execute("""
                    ALTER TABLE bookings
                    ADD COLUMN IF NOT EXISTS hall_number
                    INTEGER NOT NULL DEFAULT 1
                """)

                cur.execute("""
                    ALTER TABLE bookings
                    ADD COLUMN IF NOT EXISTS show_date
                    DATE NOT NULL DEFAULT CURRENT_DATE
                """)

                cur.execute("""
                    ALTER TABLE bookings
                    ADD COLUMN IF NOT EXISTS show_time
                    TIME NOT NULL DEFAULT '19:30'
                """)

                cur.execute("""
                    ALTER TABLE bookings
                    ADD COLUMN IF NOT EXISTS price
                    NUMERIC(10,2) NOT NULL DEFAULT 2500.00
                """)

                cur.execute("""
                    CREATE TABLE IF NOT EXISTS audit_logs (
                        id BIGSERIAL PRIMARY KEY,
                        event_type VARCHAR(100) NOT NULL,
                        service_name VARCHAR(100) NOT NULL,
                        entity_type VARCHAR(100),
                        entity_id INTEGER,
                        description TEXT,
                        event_data JSONB,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                    )
                """)

                cur.execute("""
                    CREATE TABLE IF NOT EXISTS outbox_events (
                        id BIGSERIAL PRIMARY KEY,
                        event_id UUID NOT NULL UNIQUE,
                        topic VARCHAR(150) NOT NULL,
                        event_key VARCHAR(150) NOT NULL,
                        payload JSONB NOT NULL,
                        status VARCHAR(30) NOT NULL DEFAULT 'PENDING',
                        attempts INTEGER NOT NULL DEFAULT 0,
                        created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                        published_at TIMESTAMP,
                        last_error TEXT
                    )
                """)

                cur.execute("""
                    CREATE INDEX IF NOT EXISTS idx_outbox_pending
                    ON outbox_events(status, created_at)
                    WHERE status = 'PENDING'
                """)

                cur.execute("""
                    CREATE INDEX IF NOT EXISTS
                    idx_bookings_user_id
                    ON bookings(user_id)
                """)

                cur.execute("""
                    CREATE INDEX IF NOT EXISTS
                    idx_bookings_status
                    ON bookings(status)
                """)

                cur.execute("""
                    CREATE INDEX IF NOT EXISTS
                    idx_audit_logs_created_at
                    ON audit_logs(created_at)
                """)

    finally:
        conn.close()


class BookingRequest(BaseModel):
    user_id: int = Field(gt=0)
    movie_name: str = Field(min_length=1, max_length=150)
    cinema_name: str = Field(
        default="Kinopark",
        min_length=1,
        max_length=150
    )
    hall_number: int = Field(default=1, gt=0)
    show_date: str
    show_time: str
    seat_number: str = Field(min_length=1, max_length=20)
    price: Decimal = Field(default=Decimal("2500.00"), gt=0)


def write_audit(cur, event_type, entity_id, description, data):
    cur.execute("""
        INSERT INTO audit_logs (
            event_type,
            service_name,
            entity_type,
            entity_id,
            description,
            event_data
        )
        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
    """, (
        event_type,
        "booking-service",
        "booking",
        entity_id,
        description,
        json.dumps(data, default=str)
    ))


def outbox_publisher():
    """
    Reads pending events from PostgreSQL Outbox and publishes them to Kafka.
    An event is marked PUBLISHED only after Kafka confirms delivery.
    """
    while True:
        conn = None

        try:
            conn = get_db()

            with conn:
                with conn.cursor(cursor_factory=RealDictCursor) as cur:
                    cur.execute("""
                        SELECT *
                        FROM outbox_events
                        WHERE status = 'PENDING'
                        ORDER BY created_at, id
                        LIMIT 20
                        FOR UPDATE SKIP LOCKED
                    """)

                    events = cur.fetchall()

                    for row in events:
                        delivery_result = {"error": None}

                        def delivery_report(err, message):
                            delivery_result["error"] = err

                        try:
                            producer.produce(
                                topic=row["topic"],
                                key=row["event_key"],
                                value=json.dumps(
                                    row["payload"],
                                    default=str
                                ),
                                callback=delivery_report
                            )

                            remaining = producer.flush(10)

                            if remaining > 0:
                                raise RuntimeError(
                                    "Kafka delivery timed out"
                                )

                            if delivery_result["error"] is not None:
                                raise RuntimeError(
                                    str(delivery_result["error"])
                                )

                            cur.execute("""
                                UPDATE outbox_events
                                SET status = 'PUBLISHED',
                                    published_at = CURRENT_TIMESTAMP,
                                    attempts = attempts + 1,
                                    last_error = NULL
                                WHERE id = %s
                            """, (row["id"],))

                            print(
                                f"Outbox event {row['event_id']} "
                                f"published to {row['topic']}"
                            )

                        except Exception as exc:
                            cur.execute("""
                                UPDATE outbox_events
                                SET attempts = attempts + 1,
                                    last_error = %s
                                WHERE id = %s
                            """, (str(exc), row["id"]))

                            print(
                                f"Outbox event {row['event_id']} "
                                f"was not published: {exc}"
                            )

        except Exception as exc:
            print("Outbox publisher error:", exc)

        finally:
            if conn:
                conn.close()

        threading.Event().wait(3)


@app.get("/")
def root():
    return {
        "service": "Cinema Booking Service",
        "version": "2.0.0",
        "status": "running"
    }


@app.get("/health")
def health():
    try:
        conn = get_db()
        conn.close()

        return {
            "status": "healthy",
            "database": "connected",
            "service": "booking-service"
        }

    except Exception as exc:
        raise HTTPException(
            status_code=503,
            detail=str(exc)
        )


@app.post("/bookings")
def create_booking(request: BookingRequest):
    conn = get_db()

    try:
        with conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cur:

                cur.execute("""
                    INSERT INTO bookings (
                        user_id,
                        movie_name,
                        cinema_name,
                        hall_number,
                        show_date,
                        show_time,
                        seat_number,
                        price,
                        status
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, 'CREATED'
                    )
                    RETURNING *
                """, (
                    request.user_id,
                    request.movie_name,
                    request.cinema_name,
                    request.hall_number,
                    request.show_date,
                    request.show_time,
                    request.seat_number,
                    request.price
                ))

                booking = dict(cur.fetchone())

                event = {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "BookingCreated",
                    "booking_id": booking["id"],
                    "user_id": booking["user_id"],
                    "movie_name": booking["movie_name"],
                    "cinema_name": booking["cinema_name"],
                    "hall_number": booking["hall_number"],
                    "show_date": str(booking["show_date"]),
                    "show_time": str(booking["show_time"]),
                    "seat_number": booking["seat_number"],
                    "price": str(booking["price"]),
                    "timestamp": datetime.utcnow().isoformat()
                }

                cur.execute("""
                    INSERT INTO outbox_events (
                        event_id,
                        topic,
                        event_key,
                        payload,
                        status
                    )
                    VALUES (
                        %s,
                        %s,
                        %s,
                        %s::jsonb,
                        'PENDING'
                    )
                """, (
                    event["event_id"],
                    "booking-events",
                    str(booking["id"]),
                    json.dumps(event, default=str)
                ))

                write_audit(
                    cur,
                    "BOOKING_CREATED",
                    booking["id"],
                    "Cinema ticket booking created",
                    event
                )

        return {
            "message": "Cinema booking created successfully",
            "booking": booking,
            "event": event
        }

    except IntegrityError:
        conn.rollback()

        raise HTTPException(
            status_code=409,
            detail="This seat is already booked for this show"
        )

    except Exception as exc:
        conn.rollback()

        raise HTTPException(
            status_code=500,
            detail=str(exc)
        )

    finally:
        conn.close()


@app.get("/bookings")
def get_bookings():
    conn = get_db()

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT
                    id,
                    user_id,
                    movie_name,
                    cinema_name,
                    hall_number,
                    show_date,
                    show_time,
                    seat_number,
                    price,
                    status,
                    created_at
                FROM bookings
                ORDER BY id DESC
            """)

            return cur.fetchall()

    finally:
        conn.close()


@app.get("/bookings/{booking_id}")
def get_booking(booking_id: int):
    conn = get_db()

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT
                    id,
                    user_id,
                    movie_name,
                    cinema_name,
                    hall_number,
                    show_date,
                    show_time,
                    seat_number,
                    price,
                    status,
                    created_at
                FROM bookings
                WHERE id = %s
            """, (booking_id,))

            booking = cur.fetchone()

            if not booking:
                raise HTTPException(
                    status_code=404,
                    detail="Booking not found"
                )

            return booking

    finally:
        conn.close()


def get_paid_booking(booking_id):
    conn = get_db()

    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT *
                FROM bookings
                WHERE id = %s
            """, (booking_id,))

            booking = cur.fetchone()

            if not booking:
                raise HTTPException(
                    status_code=404,
                    detail="Booking not found"
                )

            if booking["status"] != "PAID":
                raise HTTPException(
                    status_code=400,
                    detail="Ticket is not paid yet"
                )

            return booking

    finally:
        conn.close()


def ticket_html(booking):
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <title>Cinema Ticket</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body {{
                background: #171717;
                color: white;
                font-family: Arial, sans-serif;
                display: flex;
                justify-content: center;
                padding: 30px;
            }}

            .ticket {{
                background: #292929;
                border-radius: 18px;
                padding: 30px;
                max-width: 420px;
                width: 100%;
                border-top: 6px solid #dc2626;
            }}

            h1 {{
                color: #ef4444;
                text-align: center;
            }}

            .row {{
                padding: 10px 0;
                border-bottom: 1px solid #444;
            }}

            .label {{
                color: #aaa;
            }}

            .status {{
                color: #22c55e;
                font-weight: bold;
            }}

            .footer {{
                text-align: center;
                margin-top: 20px;
                color: #aaa;
            }}
        </style>
    </head>

    <body>
        <div class="ticket">
            <h1>CINEMA TICKET</h1>

            <div class="row">
                <span class="label">Movie:</span>
                {booking['movie_name']}
            </div>

            <div class="row">
                <span class="label">Cinema:</span>
                {booking['cinema_name']}
            </div>

            <div class="row">
                <span class="label">Hall:</span>
                {booking['hall_number']}
            </div>

            <div class="row">
                <span class="label">Date:</span>
                {booking['show_date']}
            </div>

            <div class="row">
                <span class="label">Time:</span>
                {booking['show_time']}
            </div>

            <div class="row">
                <span class="label">Seat:</span>
                {booking['seat_number']}
            </div>

            <div class="row">
                <span class="label">Price:</span>
                {booking['price']} KZT
            </div>

            <div class="row">
                <span class="label">Booking ID:</span>
                {booking['id']}
            </div>

            <div class="row">
                <span class="label">Status:</span>
                <span class="status">{booking['status']}</span>
            </div>

            <div class="footer">
                Thank you for choosing our cinema!
            </div>
        </div>
    </body>
    </html>
    """


@app.get(
    "/bookings/{booking_id}/ticket",
    response_class=HTMLResponse
)
def get_ticket(booking_id: int):
    booking = get_paid_booking(booking_id)

    return ticket_html(booking)


@app.get("/bookings/{booking_id}/qr")
def get_ticket_qr(booking_id: int):
    get_paid_booking(booking_id)

    ticket_url = (
        f"{TICKET_BASE_URL}/bookings/{booking_id}/ticket"
    )

    qr = qrcode.make(ticket_url)

    image_buffer = io.BytesIO()
    qr.save(image_buffer, format="PNG")
    image_buffer.seek(0)

    return StreamingResponse(
        image_buffer,
        media_type="image/png"
    )


def process_payment_event(event):
    booking_id = event.get("booking_id")

    if not booking_id:
        return

    conn = get_db()

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    UPDATE bookings
                    SET status = 'PAID'
                    WHERE id = %s
                      AND status = 'CREATED'
                """, (booking_id,))

                if cur.rowcount:
                    write_audit(
                        cur,
                        "BOOKING_PAID",
                        booking_id,
                        "Payment confirmed through Kafka",
                        event
                    )

    finally:
        conn.close()


def payment_consumer():
    consumer = Consumer({
        **KAFKA_CONFIG,
        "group.id": "booking-service-group",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False
    })

    consumer.subscribe(["payment-events"])

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print("Kafka error:", msg.error())
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))

                if event.get("event_type") == "PaymentCompleted":
                    process_payment_event(event)

                consumer.commit(
                    message=msg,
                    asynchronous=False
                )

            except Exception as exc:
                print("Payment event processing failed:", exc)

    finally:
        consumer.close()


@app.on_event("startup")
def startup_event():
    init_db()

    consumer_thread = threading.Thread(
        target=payment_consumer,
        daemon=True
    )
    consumer_thread.start()

    publisher_thread = threading.Thread(
        target=outbox_publisher,
        daemon=True
    )
    publisher_thread.start()
