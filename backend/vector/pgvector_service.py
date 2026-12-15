"""
Postgres + pgvector for all semantic indexes (listings, dealers, car knowledge, EPA master catalog).

Requires ``PGVECTOR_URL`` or ``DATABASE_URL`` and PostgreSQL with the ``vector`` extension
(``CREATE EXTENSION vector;`` once per database).

Embeddings use ``sentence-transformers`` (default ``all-MiniLM-L6-v2``, 384 dims) unless overridden.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import threading
from typing import Any

from backend.db.inventory_db import get_conn as inventory_get_conn
from backend.utils.field_clean import is_effectively_empty
from backend.vector.listings_semantic import build_semantic_listing_document

logger = logging.getLogger(__name__)

_DEFAULT_MODEL = "all-MiniLM-L6-v2"

T_LISTINGS = "listing_semantic_embeddings"
T_DEALERS = "dealer_semantic_embeddings"
T_CAR_KNOWLEDGE = "car_knowledge_embeddings"
T_MASTER_SPEC = "master_spec_embeddings"

_st_model: Any | None = None
# DSN whose schema query_cars() already ensured in this process (see query_cars).
_query_schema_dsn: str | None = None


def reset_query_schema_check() -> None:
    """Tests / tooling: the next query_cars() runs ensure_schema() again."""
    global _query_schema_dsn
    _query_schema_dsn = None


def _ensure_schema_once(conn) -> None:
    """``ensure_schema`` once per process and DSN, for the read paths of a web request.

    ensure_schema is DDL (``CREATE ... IF NOT EXISTS`` still takes a ShareLock on each
    embeddings table), so running it on every request made reads wait behind any open
    write transaction on those tables (a reindex).
    """
    global _query_schema_dsn
    url = _pg_url()
    if _query_schema_dsn != url:
        ensure_schema(conn)
        _query_schema_dsn = url


_KNOWLEDGE_THRESHOLD = 0.40


def _model_name() -> str:
    return (os.environ.get("LISTING_EMBEDDING_MODEL") or _DEFAULT_MODEL).strip() or _DEFAULT_MODEL


def _pg_url() -> str:
    return (os.environ.get("PGVECTOR_URL") or os.environ.get("DATABASE_URL") or "").strip()


def pgvector_configured() -> bool:
    """True when Postgres pgvector connection env is set (semantic search available)."""
    return bool(_pg_url())


_st_model_lock = threading.Lock()


def _encode_model():
    global _st_model
    if _st_model is None:
        # One load per process: the post_fork background warm-up and the first search
        # may ask at once, and two concurrent loads would hold two models in memory.
        with _st_model_lock:
            if _st_model is None:
                from backend.vector.embedding_model import load_sentence_transformer

                _st_model = load_sentence_transformer()
    return _st_model


def _resolve_embedding_dim() -> int:
    forced = (os.environ.get("LISTING_EMBEDDING_DIM") or "").strip()
    if forced.isdigit():
        return max(8, int(forced))
    m = _encode_model()
    try:
        return int(m.get_sentence_embedding_dimension())
    except Exception:
        return len(m.encode("x", show_progress_bar=False).tolist())


def _embed_texts(texts: list[str]) -> list[list[float]]:
    if not texts:
        return []
    model = _encode_model()
    vecs = model.encode(
        texts,
        batch_size=min(64, max(8, len(texts))),
        show_progress_bar=False,
        convert_to_numpy=True,
    )
    return [v.tolist() for v in vecs]


# Limits for connections opened while a web request waits on the answer (``interactive``):
# a blackholed host, a slow scan or a lock held elsewhere must end the request instead of
# pinning a worker thread. Reindex and ingest keep untimed connections, their statements
# legitimately run for minutes.
_INTERACTIVE_CONNECT_TIMEOUT_S = 10
_INTERACTIVE_SESSION_OPTIONS = (
    "-c statement_timeout=15000 -c lock_timeout=5000 "
    "-c idle_in_transaction_session_timeout=60000"
)


def _interactive_connect_kwargs(url: str) -> dict[str, Any]:
    """``psycopg.connect`` keywords for an interactive connection, minus what the DSN sets."""
    low = url.lower()
    kwargs: dict[str, Any] = {}
    if "connect_timeout=" not in low:
        kwargs["connect_timeout"] = _INTERACTIVE_CONNECT_TIMEOUT_S
    if "options=" not in low:
        kwargs["options"] = _INTERACTIVE_SESSION_OPTIONS
    return kwargs


def _connect(*, interactive: bool = False):
    import psycopg

    url = _pg_url()
    if not url:
        raise RuntimeError("PGVECTOR_URL or DATABASE_URL must be set for pgvector indexes")
    if interactive:
        conn = psycopg.connect(url, **_interactive_connect_kwargs(url))
    else:
        conn = psycopg.connect(url)
    try:
        from pgvector.psycopg import register_vector

        register_vector(conn)
    except ImportError as e:
        conn.close()
        raise RuntimeError("pip install pgvector psycopg[binary]") from e
    except BaseException:
        # e.g. psycopg.ProgrammingError when the server lacks the vector
        # extension — never let the just-opened connection escape unclosed.
        conn.close()
        raise
    return conn


def ensure_schema(conn) -> None:
    dim = _resolve_embedding_dim()
    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
        for ddl in (
            f"""
            CREATE TABLE IF NOT EXISTS {T_LISTINGS} (
                car_id INTEGER PRIMARY KEY,
                document_text TEXT NOT NULL,
                embedding vector({dim}) NOT NULL,
                embedding_model TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {T_DEALERS} (
                dealer_id INTEGER PRIMARY KEY,
                document_text TEXT NOT NULL,
                embedding vector({dim}) NOT NULL,
                meta JSONB,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {T_CAR_KNOWLEDGE} (
                doc_id TEXT PRIMARY KEY,
                year TEXT NOT NULL,
                make TEXT NOT NULL,
                model TEXT NOT NULL,
                trim TEXT NOT NULL DEFAULT '',
                document_text TEXT NOT NULL,
                source_url TEXT NOT NULL DEFAULT '',
                embedding vector({dim}) NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
            f"""
            CREATE TABLE IF NOT EXISTS {T_MASTER_SPEC} (
                spec_id TEXT PRIMARY KEY,
                document_text TEXT NOT NULL,
                embedding vector({dim}) NOT NULL,
                metadata JSONB NOT NULL DEFAULT '{{}}'::jsonb,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """,
        ):
            cur.execute(ddl)
        for ix in (
            f"CREATE INDEX IF NOT EXISTS ix_{T_LISTINGS}_hnsw ON {T_LISTINGS} USING hnsw (embedding vector_cosine_ops)",
            f"CREATE INDEX IF NOT EXISTS ix_{T_DEALERS}_hnsw ON {T_DEALERS} USING hnsw (embedding vector_cosine_ops)",
            f"CREATE INDEX IF NOT EXISTS ix_{T_CAR_KNOWLEDGE}_hnsw ON {T_CAR_KNOWLEDGE} USING hnsw (embedding vector_cosine_ops)",
            f"CREATE INDEX IF NOT EXISTS ix_{T_MASTER_SPEC}_hnsw ON {T_MASTER_SPEC} USING hnsw (embedding vector_cosine_ops)",
        ):
            try:
                cur.execute(ix)
            except Exception as e:
                logger.debug("index create (may exist): %s", e)
    conn.commit()


def _chunked(items: list, size: int):
    for i in range(0, len(items), size):
        yield items[i : i + size]


def _mval(x: Any, mx: int) -> str:
    if x is None or is_effectively_empty(x):
        return ""
    return str(x)[:mx]


# ── listings (hybrid search) ────────────────────────────────────────────────


def query_cars(query_text: str, n_results: int = 100) -> list[int]:
    """Return SQLite ``cars.id`` in cosine-similarity order for free-text recall."""
    q = (query_text or "").strip()
    if not q:
        return []
    n = max(1, min(int(n_results), 300))
    conn = _connect(interactive=True)
    try:
        # Once per process (per DSN), not per search: ensure_schema is nine DDL
        # statements, and CREATE INDEX IF NOT EXISTS takes a ShareLock on each
        # embeddings table even when the index exists, so every /listings?q= used to
        # wait behind any open write transaction on them (a reindex) and block it.
        _ensure_schema_once(conn)
        qv = _embed_texts([q])[0]
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT car_id FROM {T_LISTINGS}
                ORDER BY embedding <=> %s::vector
                LIMIT %s
                """,
                (qv, n),
            )
            rows = cur.fetchall()
        out: list[int] = []
        seen: set[int] = set()
        for (cid,) in rows:
            try:
                i = int(cid)
            except (TypeError, ValueError):
                continue
            if i > 0 and i not in seen:
                seen.add(i)
                out.append(i)
        return out
    finally:
        conn.close()


_DELETE_NOT_IN_IDS = (
    "DELETE FROM {table} AS t WHERE NOT EXISTS "
    "(SELECT 1 FROM unnest(%s::int[]) AS k(id) WHERE k.id = t.{key})"
)


def _reindex_listings(conn) -> int:
    conn_sql = inventory_get_conn()
    try:
        conn_sql.row_factory = sqlite3.Row
        cur_sql = conn_sql.cursor()
        try:
            cur_sql.execute(
                """
                SELECT c.*, d.city AS _dealer_city, d.state AS _dealer_state
                FROM cars c
                LEFT JOIN dealerships d ON c.dealership_registry_id = d.id
                WHERE COALESCE(c.listing_active, 1) = 1
                ORDER BY c.id
                """
            )
            rows = cur_sql.fetchall()
        except Exception:
            # Not ``sqlite3.Error``: on Postgres the driver's errors are not sqlite3's, so
            # that clause never matched and the fallback was dead.
            logger.warning("[pgvector] listing join read failed; retrying without it", exc_info=True)
            try:
                conn_sql.rollback()
            except Exception:
                pass
            cur_sql.execute("SELECT * FROM cars WHERE COALESCE(listing_active, 1) = 1 ORDER BY id")
            rows = cur_sql.fetchall()
    finally:
        conn_sql.close()

    # The index is rewritten in place (upsert per car) and rows for cars that are gone are
    # deleted only after the last batch. It used to be TRUNCATEd and committed first, so
    # semantic search saw an empty or partial index for the whole (long, CPU-embedded) run,
    # and a crash or an embedding failure midway left it that way.
    model = _model_name()
    batch_docs: list[str] = []
    batch_ids: list[int] = []
    all_ids: list[int] = []
    n = 0
    for row in rows:
        rd = dict(row)
        deal_city = rd.pop("_dealer_city", None)
        deal_state = rd.pop("_dealer_state", None)
        cid = int(rd["id"])
        doc = build_semantic_listing_document(
            rd,
            dealer_city=str(deal_city).strip() if deal_city else None,
            dealer_state=str(deal_state).strip() if deal_state else None,
        )
        batch_ids.append(cid)
        batch_docs.append(doc)
        if len(batch_docs) >= 128:
            vecs = _embed_texts(batch_docs)
            with conn.cursor() as cur:
                for i, d, e in zip(batch_ids, batch_docs, vecs, strict=True):
                    cur.execute(
                        f"""
                        INSERT INTO {T_LISTINGS} (car_id, document_text, embedding, embedding_model)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (car_id) DO UPDATE SET
                          document_text = EXCLUDED.document_text,
                          embedding = EXCLUDED.embedding,
                          embedding_model = EXCLUDED.embedding_model,
                          updated_at = NOW()
                        """,
                        (i, d, e, model),
                    )
            n += len(batch_ids)
            all_ids.extend(batch_ids)
            batch_ids.clear()
            batch_docs.clear()
            conn.commit()
    if batch_docs:
        vecs = _embed_texts(batch_docs)
        with conn.cursor() as cur:
            for i, d, e in zip(batch_ids, batch_docs, vecs, strict=True):
                cur.execute(
                    f"""
                    INSERT INTO {T_LISTINGS} (car_id, document_text, embedding, embedding_model)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (car_id) DO UPDATE SET
                      document_text = EXCLUDED.document_text,
                      embedding = EXCLUDED.embedding,
                      embedding_model = EXCLUDED.embedding_model,
                      updated_at = NOW()
                    """,
                    (i, d, e, model),
                )
        n += len(batch_ids)
        all_ids.extend(batch_ids)
        conn.commit()
    # Every batch succeeded: now drop vectors of cars that are no longer indexed.
    with conn.cursor() as cur:
        cur.execute(_DELETE_NOT_IN_IDS.format(table=T_LISTINGS, key="car_id"), (all_ids,))
    conn.commit()
    return n


def _reindex_dealers(conn) -> int:
    conn_sql = inventory_get_conn()
    try:
        cur_sql = conn_sql.cursor()
        try:
            cur_sql.execute(
                "SELECT id, name, website_url, city, state, latitude, longitude FROM dealerships ORDER BY id"
            )
            rows = cur_sql.fetchall()
        except sqlite3.Error:
            # Cannot read the registry: leave the existing dealer index alone rather
            # than emptying it (the old TRUNCATE-first flow wiped it on any read failure).
            logger.warning("[pgvector] dealer registry read failed; dealer index left as is", exc_info=True)
            return 0
    finally:
        conn_sql.close()

    model = _model_name()
    all_ids: list[int] = []
    n = 0
    for batch in _chunked(rows, 300):
        docs = []
        metas = []
        ids = []
        for r in batch:
            parts = [str(x) for x in r[1:] if x is not None and str(x).strip()]
            docs.append(" ".join(parts)[:8000])
            metas.append({"dealer_id": int(r[0]), "state": str(r[4] or "")[:8]})
            ids.append(int(r[0]))
        vecs = _embed_texts(docs)
        from psycopg.types.json import Json

        with conn.cursor() as cur:
            for did, doc, emb, meta in zip(ids, docs, vecs, metas, strict=True):
                cur.execute(
                    f"""
                    INSERT INTO {T_DEALERS} (dealer_id, document_text, embedding, meta)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (dealer_id) DO UPDATE SET
                      document_text = EXCLUDED.document_text,
                      embedding = EXCLUDED.embedding,
                      meta = EXCLUDED.meta,
                      updated_at = NOW()
                    """,
                    (did, doc, emb, Json(meta)),
                )
        n += len(batch)
        all_ids.extend(ids)
        conn.commit()
    # Same in-place rewrite as the listings index: drop vectors of dealers that are gone
    # only once every batch is written (a TRUNCATE up front left the index empty on failure).
    with conn.cursor() as cur:
        cur.execute(_DELETE_NOT_IN_IDS.format(table=T_DEALERS, key="dealer_id"), (all_ids,))
    conn.commit()
    return n


def reindex_all() -> dict[str, int]:
    """Rebuild the listing and dealer pgvector tables."""
    conn = _connect()
    try:
        ensure_schema(conn)
        return {
            "inventory_cars": _reindex_listings(conn),
            "inventory_dealers": _reindex_dealers(conn),
        }
    finally:
        conn.close()


def reindex_inventory_only() -> dict[str, int]:
    """Rebuild listing + dealer embeddings only ."""
    conn = _connect()
    try:
        ensure_schema(conn)
        return {
            "inventory_cars": _reindex_listings(conn),
            "inventory_dealers": _reindex_dealers(conn),
        }
    finally:
        conn.close()


# ── car knowledge cache ─────────────────────────────────────────────────────


def _knowledge_doc_id(year: Any, make: str, model: str, trim: str = "") -> str:
    parts = [str(year or ""), make or "", model or "", trim or ""]
    slug = "_".join(
        re.sub(r"[^\w]", "-", p.strip().lower()).strip("-")
        for p in parts
        if p.strip()
    )
    return f"know-{slug}"[:200]


def get_model_knowledge(year: Any, make: str, model: str) -> tuple[str, str] | tuple[None, None]:
    try:
        q = f"{year} {make} {model} engine specs reliability powertrain review"
        conn = _connect(interactive=True)
        try:
            _ensure_schema_once(conn)
            qv = _embed_texts([q])[0]
            y = str(year)
            mk = (make or "").strip().lower()
            md = (model or "").strip().lower()
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT document_text, source_url, embedding <=> %s::vector AS dist
                    FROM {T_CAR_KNOWLEDGE}
                    WHERE year = %s AND lower(make) = %s AND lower(model) = %s
                    ORDER BY embedding <=> %s::vector
                    LIMIT 3
                    """,
                    (qv, y, mk, md, qv),
                )
                row = cur.fetchone()
            if not row:
                return None, None
            doc, url, dist = row[0], row[1] or "", float(row[2])
            if dist <= _KNOWLEDGE_THRESHOLD and len(doc or "") >= 80:
                return doc, url
            return None, None
        finally:
            conn.close()
    except Exception as exc:
        logger.warning("[pgvector] get_model_knowledge failed: %s", exc)
        return None, None


def add_model_knowledge(
    year: Any,
    make: str,
    model: str,
    text: str,
    source_url: str,
    trim: str = "",
) -> bool:
    try:
        if not (text or "").strip():
            return False
        doc_id = _knowledge_doc_id(year, make, model, trim)
        conn = _connect()
        try:
            ensure_schema(conn)
            emb = _embed_texts([text[:8000]])[0]
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    INSERT INTO {T_CAR_KNOWLEDGE}
                        (doc_id, year, make, model, trim, document_text, source_url, embedding)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (doc_id) DO UPDATE SET
                        document_text = EXCLUDED.document_text,
                        source_url = EXCLUDED.source_url,
                        embedding = EXCLUDED.embedding,
                        updated_at = NOW()
                    """,
                    (
                        doc_id,
                        str(year),
                        (make or "").strip().lower(),
                        (model or "").strip().lower(),
                        (trim or "").strip().lower(),
                        text[:8000],
                        source_url or "",
                        emb,
                    ),
                )
            conn.commit()
            return True
        finally:
            conn.close()
    except Exception as exc:
        logger.warning("[pgvector] add_model_knowledge failed: %s", exc)
        return False


# ── EPA master spec catalog (ingest_master_specs + MasterCatalog) ───────────


def master_spec_catalog_nonempty() -> bool:
    try:
        conn = _connect()
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT 1 FROM {T_MASTER_SPEC} LIMIT 1")
                return cur.fetchone() is not None
        finally:
            conn.close()
    except Exception:
        return False


def master_spec_truncate() -> None:
    conn = _connect()
    try:
        ensure_schema(conn)
        with conn.cursor() as cur:
            cur.execute(f"TRUNCATE {T_MASTER_SPEC}")
        conn.commit()
    finally:
        conn.close()


def master_spec_upsert_batch(
    ids: list[str],
    documents: list[str],
    metadatas: list[dict[str, Any]],
    embeddings: list[list[float]],
) -> None:
    from psycopg.types.json import Json

    conn = _connect()
    try:
        ensure_schema(conn)
        with conn.cursor() as cur:
            for sid, doc, meta, emb in zip(ids, documents, metadatas, embeddings, strict=True):
                cur.execute(
                    f"""
                    INSERT INTO {T_MASTER_SPEC} (spec_id, document_text, embedding, metadata)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (spec_id) DO UPDATE SET
                        document_text = EXCLUDED.document_text,
                        embedding = EXCLUDED.embedding,
                        metadata = EXCLUDED.metadata,
                        updated_at = NOW()
                    """,
                    (sid, doc, emb, Json(meta)),
                )
        conn.commit()
    finally:
        conn.close()


def master_catalog_query(
    query_embedding: list[float],
    *,
    n_results: int = 5,
) -> tuple[list[str], list[dict[str, Any]], list[float], list[str]]:
    """Returns (ids, metadatas_as_dict, distances, documents)."""
    conn = _connect(interactive=True)
    try:
        _ensure_schema_once(conn)
        n = max(1, min(n_results, 50))
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT spec_id, metadata, embedding <=> %s::vector, document_text
                FROM {T_MASTER_SPEC}
                ORDER BY embedding <=> %s::vector
                LIMIT %s
                """,
                (query_embedding, query_embedding, n),
            )
            rows = cur.fetchall()
        ids: list[str] = []
        metas: list[dict[str, Any]] = []
        dists: list[float] = []
        docs: list[str] = []
        for sid, meta, dist, doc in rows:
            ids.append(str(sid))
            if isinstance(meta, dict):
                metas.append(meta)
            else:
                metas.append(dict(meta) if meta else {})
            dists.append(float(dist))
            docs.append(doc or "")
        return ids, metas, dists, docs
    finally:
        conn.close()
