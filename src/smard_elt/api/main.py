from fastapi import FastAPI

from smard_elt import __version__
from smard_elt.logging import configure_logging

configure_logging()

app = FastAPI(
    title="SMARD ELT & Data Quality Monitor",
    version=__version__,
    description="Analytics & data quality API for German electricity generation and spot prices.",
)


@app.get("/health", tags=["system"])
def health_check() -> dict[str, str]:
    """Return service health status."""
    return {"status": "ok", "version": __version__}
