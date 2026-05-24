from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from services.backend_api.app.routes import creators, features, gdpr, health, metrics

app = FastAPI(
    title="StreamPulse Analytics API",
    description="Backend API for real-time live streaming analytics, creator insights, investor metrics, and feature-store access.",
    version="0.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(health.router)
app.include_router(metrics.router)
app.include_router(creators.router)
app.include_router(gdpr.router)
app.include_router(features.router)


@app.get("/")
def root():
    return {
        "service": "StreamPulse Analytics API",
        "docs": "/docs",
        "health": "/health",
    }
