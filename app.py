from contextlib import asynccontextmanager

from fastapi import FastAPI

from api.routes import router
from database.session import init_db
from settings import Settings, logger


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    logger.info("Database schema initialized")
    yield


app = FastAPI(
    title=Settings.APP_NAME,
    description=Settings.APP_DESCRIPTION,
    version="1.0.0",
    lifespan=lifespan,
)
app.include_router(router)
