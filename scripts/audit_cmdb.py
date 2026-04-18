#!/usr/bin/env python3
"""
scripts/audit_cmdb.py — Check which entities from ENTITY_PROJECT_MAP have
matching CIs in ServiceNow CMDB. Run before go-live to identify gaps.

Usage:
  python3 scripts/audit_cmdb.py
"""
import os, asyncio, httpx, json

ENTITY_MAP = json.loads(os.environ.get("ENTITY_PROJECT_MAP", "{}"))

async def get_snow_token() -> str:
    async with httpx.AsyncClient() as c:
        r = await c.post(
            f"{os.environ['SNOW_INSTANCE_URL']}/oauth_token.do",
            data={"grant_type": "client_credentials",
                  "client_id": os.environ["SNOW_CLIENT_ID"],
                  "client_secret": os.environ["SNOW_CLIENT_SECRET"]},
        )
        return r.json()["access_token"]

async def check_ci(entity: str, token: str) -> dict:
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.get(
            f"{os.environ['SNOW_INSTANCE_URL']}/api/now/table/cmdb_ci",
            params={"name": entity, "sysparm_limit": 1},
            headers={"Authorization": f"Bearer {token}"},
        )
        results = r.json().get("result", [])
        return {"entity": entity, "found": bool(results),
                "sys_id": results[0]["sys_id"] if results else None}
    

async def main():
    token = await get_snow_token()
    results = await asyncio.gather(*[check_ci(e, token) for e in ENTITY_MAP.keys()])
    print(f"\n{'Entity':<30} {'Found':<8} {'Sys ID'}")
    print("─" * 70)
    missing = []
    for r in results:
        status = "✓" if r["found"] else "✗ MISSING"
        print(f"{r['entity']:<30} {status:<8} {r['sys_id'] or ''}")
        if not r["found"]:
            missing.append(r["entity"])
    print()
    if missing:
        print(f"⚠ {len(missing)} CI(s) missing from CMDB:")
        for m in missing:
            print(f"  - {m}")
        print("\nAdd missing CIs in ServiceNow before go-live.")
        print("Incidents for these entities will be created without CI linkage.")
    else:
        print("✓ All entities found in CMDB.")

if __name__ == "__main__":
    asyncio.run(main())
