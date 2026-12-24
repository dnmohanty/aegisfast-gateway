import argparse
import asyncio
import json
import os
from typing import Any

import httpx

DEFAULT_ALLOWED_MODELS = ["fast-chat", "chaos-chat", "mock-fast", "mock-chaos"]


async def bootstrap_sandbox(
    client: httpx.AsyncClient,
    admin_key: str,
    tenant_name: str = "founder-demo-sandbox",
    key_name: str = "public-sandbox-key",
    rpm_limit: int = 20,
    tpm_limit: int = 50000,
    budget_cap_usd: str = "0.500000",
) -> dict[str, Any]:
    headers = {"X-Admin-Key": admin_key}
    tenants_resp = await client.get("/admin/tenants", headers=headers)
    tenants_resp.raise_for_status()
    existing = next(
        (t for t in tenants_resp.json() if t.get("name") == tenant_name),
        None,
    )

    if existing is not None:
        tenant_id = str(existing["id"])
    else:
        create_tenant = await client.post(
            "/admin/tenants",
            headers=headers,
            json={"name": tenant_name},
        )
        create_tenant.raise_for_status()
        tenant_id = str(create_tenant.json()["id"])

    create_key = await client.post(
        "/admin/keys",
        headers=headers,
        json={
            "tenant_id": tenant_id,
            "name": key_name,
            "allowed_models": DEFAULT_ALLOWED_MODELS,
            "rpm_limit": rpm_limit,
            "tpm_limit": tpm_limit,
            "budget_cap_usd": budget_cap_usd,
        },
    )
    create_key.raise_for_status()
    result: dict[str, Any] = create_key.json()
    return result


async def _run_cli(args: argparse.Namespace) -> None:
    async with httpx.AsyncClient(base_url=args.url.rstrip("/"), timeout=15.0) as client:
        data = await bootstrap_sandbox(
            client=client,
            admin_key=args.admin_key,
            tenant_name=args.tenant,
            key_name=args.key_name,
            rpm_limit=args.rpm,
            tpm_limit=args.tpm,
            budget_cap_usd=args.budget,
        )
    print(json.dumps(data, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="Bootstrap a capped sandbox virtual key")
    parser.add_argument("--url", default=os.getenv("GATEWAY_URL", "http://127.0.0.1:8000"))
    parser.add_argument(
        "--admin-key", default=os.getenv("ADMIN_MASTER_KEY", "dev-master-key-change-me")
    )
    parser.add_argument("--tenant", default="founder-demo-sandbox")
    parser.add_argument("--key-name", default="public-sandbox-key")
    parser.add_argument("--rpm", type=int, default=20)
    parser.add_argument("--tpm", type=int, default=50000)
    parser.add_argument("--budget", default="0.500000")
    asyncio.run(_run_cli(parser.parse_args()))


if __name__ == "__main__":
    main()
