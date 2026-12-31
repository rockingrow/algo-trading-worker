from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from worker.instance import claim_database
from worker.logger import get_logger
from worker.market import create_market_orchestrator
from worker.services.db_service import DBService
from worker.settings import settings

log = get_logger("worker.app")


@asynccontextmanager
async def lifespan(app: FastAPI):
  # Start the background worker that forwards ERROR logs to Telegram. Cheap and
  # idempotent when the feature is disabled (no records ever reach the handler).
  if settings.telegram.enabled and settings.telegram.log_errors_enabled:
    from worker.services.notification_service import telegram_log_handler

    telegram_log_handler.start()

  with claim_database(
    settings.database.file,
    settings.account_id,
    settings.crypto.testnet if settings.market_type == "CRYPTO" else False,
  ):
    db_service = DBService()
    db_service.initialize()
    if settings.prop.enabled:
      db_service.positions.verify_trading_store()
    processor = create_market_orchestrator(settings.flat_dump())
    app.state.market_processor = processor
    await processor.startup()
    try:
      yield
    finally:
      await processor.shutdown()
      if settings.telegram.enabled and settings.telegram.log_errors_enabled:
        telegram_log_handler.stop()


def create_app() -> FastAPI:
  """Build and return the FastAPI application with all routes wired up."""
  app = FastAPI(
    title="Worker algo trading",
    description="Worker process for algo trading.",
    version="1.0.0",
    lifespan=lifespan,
  )

  @app.get("/healthz")
  async def health():
    processor = getattr(app.state, "market_processor", None)
    if processor is None or not processor.is_alive():
      raise HTTPException(503, "Worker unavailable")
    return {"alive": True}

  @app.get("/readyz")
  async def ready():
    await health()
    if not getattr(app.state.market_processor, "is_ready", lambda: False)():
      raise HTTPException(503, "Worker not ready")
    return {"ready": True}

  return app
