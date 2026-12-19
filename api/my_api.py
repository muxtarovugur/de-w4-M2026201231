import datetime as dt
import random
from fastapi import FastAPI, Query, Response
from fastapi.responses import JSONResponse

app = FastAPI(title="My Week 4 Sensor API", version="1.0.0")

SID = 2026201231
CITY = "Gəncə"
SENSORS = [f"S{SID % 97:02d}-{i}" for i in range(1, 4 + SID % 4)]
FAIL_RATE = 0.16


def generate_readings(day: str):
    r = random.Random(f"{SID}-{day}")
    return [
        {
            "sensor": s,
            "city": CITY,
            "ts": f"{day}T{h:02d}:00:00",
            "temp_c": round(r.gauss(12, 6), 1),
            "pm25": max(0, round(r.gauss(25, 12), 1)),
        }
        for s in SENSORS
        for h in range(24)
    ]


@app.get("/health")
def health():
    return {"status": "ok", "city": CITY, "sensors": len(SENSORS)}


@app.get("/v1/readings")
def get_readings(
    date: str = Query(default_factory=lambda: dt.date.today().isoformat()),
    page: int = Query(default=1, ge=1),
    per_page: int = Query(default=20, ge=1, le=100),
):
    x = random.random()
    if x < FAIL_RATE / 3:
        return Response(status_code=429, headers={"Retry-After": "2"})
    if x < FAIL_RATE:
        return JSONResponse(status_code=503, content={"detail": "Service temporarily unavailable"})

    all_rows = generate_readings(date)
    chunk = all_rows[(page - 1) * per_page : page * per_page]
    return {"city": CITY, "page": page, "items": chunk}
