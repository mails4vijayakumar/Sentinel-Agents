"""
Agent 6 — KB Recommender Agent
Searches Confluence with 3-tier CQL queries, scores articles with a 6-factor
model, and attaches the top 3 to the ServiceNow incident.
"""
import os, httpx, logging, asyncio
from datetime import datetime, timezone
from bs4 import BeautifulSoup
from fastapi import FastAPI, Header, HTTPException

import sys; sys.path.insert(0, "/app/shared")
from models import NotifiedIncidentEvent, KBEnrichedIncidentEvent, KBArticle
from redis_client import store_pipeline_event

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("agent6")
app = FastAPI(title="Agent 6 — KB Recommender")

SPACE_MAP = {
    "application_error": "CONFLUENCE_SPACE_APP",
    "infrastructure":    "CONFLUENCE_SPACE_INFRA",
    "database_error":    "CONFLUENCE_SPACE_DBA",
    "unknown":           "CONFLUENCE_SPACE_APP",
}


def get_cql_queries(event: NotifiedIncidentEvent) -> list[tuple[int, str]]:
    space = os.environ.get(SPACE_MAP[event.error_category], "APP")
    entity = event.entity_name
    etype = event.error_type.replace("_", " ")
    return [
        (1, f'space = "{space}" AND type = "page" AND (title ~ "{entity}" OR text ~ "{entity}") '
            f'AND text ~ "{etype}" AND label != "archived"'),
        (2, f'space = "{space}" AND type = "page" AND text ~ "{etype}" '
            f'AND (label = "runbook" OR label = "troubleshooting") AND label != "archived"'),
        (3, f'type = "page" AND (label = "runbook" OR label = "incident-response") '
            f'AND text ~ "{event.snow_category}" AND label != "archived"'),
    ]


async def search_confluence(cql: str, tier: int) -> list[dict]:
    try:
        async with httpx.AsyncClient(timeout=12.0) as client:
            r = await client.get(
                f"{os.environ['CONFLUENCE_BASE_URL']}/rest/api/content/search",
                params={"cql": cql, "limit": 5, "expand": "metadata.labels,version,body.storage"},
                auth=(os.environ["CONFLUENCE_EMAIL"], os.environ["CONFLUENCE_API_TOKEN"]),
            )
            if r.status_code == 200:
                results = r.json().get("results", [])
                for res in results:
                    res["_tier"] = tier
                return results
    except Exception as e:
        log.warning(f"Confluence search tier {tier} failed: {e}")
    return []


def extract_content(body_storage: str) -> dict:
    soup = BeautifulSoup(body_storage, "html.parser")
    text = soup.get_text(" ")
    steps = [li.get_text(strip=True) for li in soup.find_all("li")[:10]]
    code_blocks = [c.get_text(strip=True) for c in soup.find_all(["code", "pre"])[:5]]
    headings = [h.get_text(strip=True) for h in soup.find_all(["h1","h2","h3","h4"])]
    return {"text": text, "steps": steps, "code_blocks": code_blocks, "headings": headings}


def score_article(article: dict, event: NotifiedIncidentEvent, content: dict) -> float:
    entity = event.entity_name.lower()
    etype = event.error_type.lower().replace("_", " ")
    title = article.get("title", "").lower()
    text = content["text"].lower()
    labels = [l["name"] for l in article.get("metadata", {}).get("labels", {}).get("results", [])]
    tier = article.get("_tier", 3)

    # 1. Term match (30%)
    terms = [entity, etype] + etype.split()
    title_hits = sum(2 for t in terms if t in title)
    body_hits = sum(1 for t in terms if t in text)
    term_score = min(1.0, (title_hits + body_hits) / max(len(terms) * 2, 1))

    # 2. Structural match (20%)
    has_runbook = any(l in ["runbook", "troubleshooting"] for l in labels)
    has_resolution = any(h in ["resolution", "fix", "remediation", "steps"] for h in
                         [h.lower() for h in content["headings"]])
    structural_score = (0.6 if has_runbook else 0) + (0.4 if has_resolution else 0)

    # 3. Tier bonus (15%)
    tier_scores = {1: 1.0, 2: 0.6, 3: 0.3}
    tier_score = tier_scores.get(tier, 0.3)

    # 4. Recency (15%)
    try:
        updated = article.get("version", {}).get("when", "")[:10]
        days = (datetime.now(timezone.utc).date() - datetime.fromisoformat(updated).date()).days
        if days <= 30: recency = 1.0
        elif days <= 90: recency = 0.8
        elif days <= 180: recency = 0.6
        elif days <= 365: recency = 0.4
        else: recency = 0.2
    except Exception:
        recency = 0.5

    # 5. Completeness (10%)
    has_steps = len(content["steps"]) >= 3
    has_code = len(content["code_blocks"]) > 0
    has_words = len(content["text"].split()) >= 150
    completeness = (0.4 if has_steps else 0) + (0.3 if has_code else 0) + (0.3 if has_words else 0)

    # 6. Space relevance (10%)
    expected_space = os.environ.get(SPACE_MAP[event.error_category], "APP")
    article_space = article.get("space", {}).get("key", "")
    space_score = 1.0 if article_space == expected_space else 0.3

    total = (term_score * 30 + structural_score * 20 + tier_score * 15 +
             recency * 15 + completeness * 10 + space_score * 10)
    return round(total, 1)


def is_stale(article: dict) -> bool:
    try:
        updated = article.get("version", {}).get("when", "")[:10]
        days = (datetime.now(timezone.utc).date() - datetime.fromisoformat(updated).date()).days
        return days > 540  # 18 months
    except Exception:
        return False


@app.post("/intake/notified-incident-event")
async def intake(event: NotifiedIncidentEvent, x_agent5_token: str = Header(None)):
    if x_agent5_token != os.environ.get("AGENT6_SECRET"):
        raise HTTPException(401, "Invalid token")

    # Run tiered searches in parallel
    queries = get_cql_queries(event)
    results_lists = await asyncio.gather(*[search_confluence(cql, tier) for tier, cql in queries])
    all_articles = [a for sublist in results_lists for a in sublist]

    # Deduplicate by ID
    seen_ids = set()
    unique = []
    for a in all_articles:
        aid = a.get("id")
        if aid not in seen_ids:
            seen_ids.add(aid)
            unique.append(a)

    # Score
    scored = []
    for article in unique[:15]:
        body_storage = article.get("body", {}).get("storage", {}).get("value", "")
        content = extract_content(body_storage)
        score = score_article(article, event, content)
        scored.append((score, article, content))

    scored.sort(key=lambda x: x[0], reverse=True)
    top3 = scored[:3]

    kb_articles = []
    for score, article, content in top3:
        base_url = os.environ.get("CONFLUENCE_BASE_URL", "")
        web_ui = article.get("_links", {}).get("webui", "")
        kb_articles.append(KBArticle(
            article_id=article.get("id", ""),
            title=article.get("title", ""),
            url=f"{base_url}{web_ui}",
            space=article.get("space", {}).get("key", ""),
            score=score,
            tier=article.get("_tier", 3),
            updated_by=article.get("version", {}).get("by", {}).get("displayName"),
            updated_at=article.get("version", {}).get("when", "")[:10],
            resolution_steps=content["steps"][:6],
            key_commands=content["code_blocks"][:3],
            staleness_warning=is_stale(article),
        ))

    enriched = KBEnrichedIncidentEvent(
        **event.model_dump(),
        kb_articles_found=len(kb_articles),
        kb_articles=kb_articles,
    )

    await store_pipeline_event(event.pipeline_run_id, 6, enriched.model_dump(mode="json"))

    async with httpx.AsyncClient(timeout=15.0) as client:
        await client.post(
            f"{os.environ['AGENT7_ENDPOINT']}/intake/kb-enriched-event",
            json=enriched.model_dump(mode="json"),
            headers={"X-Agent6-Token": os.environ["AGENT7_SECRET"]},
        )

    log.info(f"[{event.pipeline_run_id}] KB: {len(kb_articles)} articles attached")
    return {"status": "acknowledged", "articles_found": len(kb_articles)}


@app.get("/health")
async def health():
    return {"agent": "agent6-kb-recommender", "status": "healthy"}
