import uuid
from contextlib import contextmanager

from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import Session, sessionmaker

from database.tables import Base
from settings import Settings, logger


engine_kwargs = {"future": True}
if Settings.DATABASE_URL.startswith("sqlite"):
    engine_kwargs["connect_args"] = {"check_same_thread": False}

engine = create_engine(Settings.DATABASE_URL, **engine_kwargs)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)


def init_db() -> None:
    Base.metadata.create_all(bind=engine)
    migrate_legacy_schema()


def migrate_legacy_schema() -> None:
    inspector = inspect(engine)
    if not inspector.has_table("batch_transactions"):
        return

    columns = {column["name"] for column in inspector.get_columns("batch_transactions")}
    with engine.begin() as connection:
        if "id" not in columns:
            logger.info("Adding missing batch_transactions.id column")
        connection.execute(
            text("ALTER TABLE batch_transactions ADD COLUMN IF NOT EXISTS id VARCHAR(36)")
        )

        if "chunk_count" not in columns:
            logger.info("Adding missing batch_transactions.chunk_count column")
        connection.execute(
            text(
                "ALTER TABLE batch_transactions "
                "ADD COLUMN IF NOT EXISTS chunk_count INTEGER NOT NULL DEFAULT 0"
            )
        )

        rows = connection.execute(
            text(
                "SELECT batch_id, file_id, batch_index, service_type "
                "FROM batch_transactions WHERE id IS NULL OR id = ''"
            )
        ).all()
        for row in rows:
            connection.execute(
                text(
                    "UPDATE batch_transactions SET id = :id "
                    "WHERE batch_id = :batch_id AND file_id = :file_id "
                    "AND batch_index = :batch_index AND service_type = :service_type "
                    "AND (id IS NULL OR id = '')"
                ),
                {
                    "id": str(uuid.uuid4()),
                    "batch_id": row.batch_id,
                    "file_id": row.file_id,
                    "batch_index": row.batch_index,
                    "service_type": row.service_type,
                },
            )

        if "total_chunks" in columns:
            connection.execute(
                text(
                    "UPDATE batch_transactions "
                    "SET chunk_count = COALESCE(total_chunks, 0) "
                    "WHERE chunk_count IS NULL OR chunk_count = 0"
                )
            )


@contextmanager
def get_session() -> Session:
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
