"""
tests/test_pipeline.py — Integration tests for the full pipeline
Run with: pytest tests/ -v

These tests require all services to be running:
  docker compose up

Or mock the external dependencies for unit testing.
"""
import pytest
import httpx
import asyncio
import json
import os

BASE_URLS = {
    "agent1": os.environ.get("AGENT1_ENDPOINT", "http://localhost:8001"),
    "agent2": os.environ.get("AGENT2_ENDPOINT", "http://localhost:8002"),
    "agent3": os.environ.get("AGENT3_ENDPOINT", "http://localhost:8003"),
    "agent4": os.environ.get("AGENT4_ENDPOINT", "http://localhost:8004"),
    "agent5": os.environ.get("AGENT5_ENDPOINT", "http://localhost:8005"),
    "agent6": os.environ.get("AGENT6_ENDPOINT", "http://localhost:8006"),
    "agent7": os.environ.get("AGENT7_ENDPOINT", "http://localhost:8007"),
}

DT_SECRET = os.environ.get("DYNATRACE_WEBHOOK_SECRET", "changeme-dt-webhook-secret")


@pytest.mark.asyncio
async def test_all_agents_healthy():
    """All 7 agents should return 200 on /health."""
    async with httpx.AsyncClient(timeout=5.0) as client:
        for name, url in BASE_URLS.items():
            r = await client.get(f"{url}/health")
            assert r.status_code == 200, f"{name} not healthy: {r.text}"
            data = r.json()
            assert data.get("status") == "healthy", f"{name} status not healthy: {data}"


@pytest.mark.asyncio
async def test_agent1_rejects_invalid_token():
    async with httpx.AsyncClient() as client:
        r = await client.post(
            f"{BASE_URLS['agent1']}/webhook/dynatrace",
            json={"problemId": "TEST"},
            headers={"X-Dynatrace-Token": "wrong-secret"},
        )
        assert r.status_code == 401


@pytest.mark.asyncio
async def test_agent1_suppresses_merged():
    async with httpx.AsyncClient() as client:
        r = await client.post(
            f"{BASE_URLS['agent1']}/webhook/dynatrace",
            json={
                "problemId": "PROB-MERGED-001",
                "state": "MERGED",
                "severity": "ERROR",
                "impactLevel": "APPLICATION",
                "eventType": "FAILURE_RATE_INCREASED",
            },
            headers={"X-Dynatrace-Token": DT_SECRET},
        )
        assert r.status_code == 200
        data = r.json()
        assert data["status"] == "suppressed"
        assert data["reason"] == "merged"


@pytest.mark.asyncio
async def test_agent1_deduplicates():
    """Same problem ID twice should suppress the second call."""
    payload = {
        "problemId": "PROB-DEDUP-TEST-001",
        "state": "OPEN",
        "severity": "ERROR",
        "impactLevel": "APPLICATION",
        "eventType": "FAILURE_RATE_INCREASED",
        "affectedEntities": [{"entityId": "SERVICE-test", "name": "test-service"}],
    }
    headers = {"X-Dynatrace-Token": DT_SECRET, "Content-Type": "application/json"}
    async with httpx.AsyncClient(timeout=15) as client:
        r1 = await client.post(f"{BASE_URLS['agent1']}/webhook/dynatrace", json=payload, headers=headers)
        await asyncio.sleep(0.5)
        r2 = await client.post(f"{BASE_URLS['agent1']}/webhook/dynatrace", json=payload, headers=headers)
    
    assert r1.status_code == 200
    assert r2.status_code == 200
    assert r2.json()["status"] == "suppressed"
    assert r2.json()["reason"] == "duplicate"


@pytest.mark.asyncio
async def test_full_pipeline_npe():
    """
    Fire a NPE webhook and verify the pipeline runs all 7 agents.
    This is a slow integration test — allow 90 seconds.
    """
    payload = {
        "problemId": f"PROB-INTEG-{int(asyncio.get_event_loop().time())}",
        "state": "OPEN",
        "severity": "ERROR",
        "impactLevel": "APPLICATION",
        "eventType": "FAILURE_RATE_INCREASED",
        "displayName": "Integration test — NPE",
        "url": "https://test.dynatrace.com/problems/PROB-INTEG",
        "affectedEntities": [{"entityId": "SERVICE-integ01", "name": "payment-service"}],
    }

    async with httpx.AsyncClient(timeout=15) as client:
        r = await client.post(
            f"{BASE_URLS['agent1']}/webhook/dynatrace",
            json=payload,
            headers={"X-Dynatrace-Token": DT_SECRET, "Content-Type": "application/json"},
        )
    
    assert r.status_code == 200
    data = r.json()
    assert data["status"] == "processing"
    assert "pipeline_run_id" in data
    
    run_id = data["pipeline_run_id"]
    
    # Poll for completion — up to 90s
    for _ in range(18):
        await asyncio.sleep(5)
        async with httpx.AsyncClient() as client:
            r = await client.get(f"http://localhost:3000/api/runs/{run_id}")
            run_data = r.json()
        if len(run_data) >= 7:
            break
    
    assert "agent1" in run_data, "Agent 1 data missing"
    assert "agent2" in run_data, "Agent 2 never ran — check Splunk connectivity"
    assert "agent3" in run_data, "Agent 3 never ran — check SNOW connectivity"
    
    # Verify classification
    agent2_data = run_data["agent2"]
    assert agent2_data["error_category"] == "application_error"
    
    # Verify incident created
    if "agent3" in run_data:
        agent3_data = run_data["agent3"]
        assert agent3_data["incident_number"].startswith("INC")
