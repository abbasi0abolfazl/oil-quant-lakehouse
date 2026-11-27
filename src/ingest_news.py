"""
Ingest oil-market RSS news into Elasticsearch with an explicit mapping
and deterministic document IDs (idempotent).
"""

from __future__ import annotations

from calendar import timegm
from datetime import datetime, timezone
import hashlib
import os
from typing import Any, Final

from elasticsearch import Elasticsearch
import feedparser

ES_URL: Final[str] = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
INDEX_NAME: Final[str] = os.getenv("OIL_EVENTS_INDEX", "oil_events")
RSS_FEEDS: Final[dict[str, str]] = {
    "oilprice": "https://oilprice.com/rss/main",
}

OIL_EVENTS_MAPPING: Final[dict[str, Any]] = {
    "mappings": {
        "properties": {
            "published_at": {"type": "date"},
            "ingested_at": {"type": "date"},
            "title": {"type": "text"},
            "summary": {"type": "text"},
            "source": {"type": "keyword"},
            "event_type": {"type": "keyword"},
            "url": {"type": "keyword"},
        }
    }
}


def ensure_index(es: Elasticsearch, index_name: str) -> None:
    """Create the Elasticsearch index with explicit mapping if missing."""
    if not es.indices.exists(index=index_name):
        es.indices.create(index=index_name, body=OIL_EVENTS_MAPPING)


def parse_published(entry: Any) -> str:
    """Convert feedparser struct_time to an ISO-8601 UTC timestamp."""
    parsed = getattr(entry, "published_parsed", None)
    if parsed:
        ts = timegm(parsed)
        return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()
    return datetime.now(timezone.utc).isoformat()


def make_doc_id(url: str) -> str:
    """Deterministic ID from URL so re-runs update rather than duplicate."""
    return hashlib.sha256(url.encode("utf-8")).hexdigest()[:16]


def ingest_feeds() -> int:
    es = Elasticsearch(ES_URL)
    ensure_index(es, INDEX_NAME)

    now_iso = datetime.now(timezone.utc).isoformat()
    indexed_count = 0

    for source_name, feed_url in RSS_FEEDS.items():
        feed = feedparser.parse(feed_url)
        for entry in feed.entries:
            url = getattr(entry, "link", "").strip()
            title = getattr(entry, "title", "").strip()
            if not url or not title:
                continue

            doc = {
                "published_at": parse_published(entry),
                "ingested_at": now_iso,
                "title": title,
                "summary": getattr(entry, "summary", "").strip(),
                "source": source_name,
                "event_type": "news",
                "url": url,
            }
            es.index(index=INDEX_NAME, id=make_doc_id(url), document=doc)
            indexed_count += 1

    es.indices.refresh(index=INDEX_NAME)
    print(f"[news] indexed={indexed_count} index={INDEX_NAME} es={ES_URL}")
    return indexed_count


if __name__ == "__main__":
    ingest_feeds()
