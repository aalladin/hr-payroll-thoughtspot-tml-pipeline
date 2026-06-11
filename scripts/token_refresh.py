# ============================================================
# ThoughtSpot Token Refresh Script (Multi-Cluster)
# Schedule as Databricks Job: every 12 hours
# Cron: 0 0 */12 * * ? *
# Refreshes tokens for all configured ThoughtSpot clusters
# ============================================================

import requests
from datetime import datetime
from databricks.sdk import WorkspaceClient

SECRET_SCOPE = "thoughtspot"
TOKEN_VALIDITY = 86400  # 24 hours

# Cluster configurations
CLUSTERS = {
    "databricks-emea": {
        "ts_base_url": "https://databricks-emea.thoughtspot.cloud",
        "username_key": "username",
        "password_key": "password",
        "token_key": "api-token",
    },
    "summit2026": {
        "ts_base_url": "https://summit2026.thoughtspotstaging.cloud",
        "username_key": "username-summit",
        "password_key": "password-summit",
        "token_key": "api-token-summit",
    },
}


def refresh_token(cluster_name, config):
    """Refresh ThoughtSpot bearer token for a single cluster."""
    print(f"\nRefreshing token for {cluster_name}...")

    # Read credentials from secrets
    username = dbutils.secrets.get(scope=SECRET_SCOPE, key=config["username_key"])
    password = dbutils.secrets.get(scope=SECRET_SCOPE, key=config["password_key"])

    # Request new token
    resp = requests.post(
        f"{config['ts_base_url']}/api/rest/2.0/auth/token/full",
        json={
            "username": username,
            "password": password,
            "validity_time_in_sec": TOKEN_VALIDITY
        },
        headers={"Content-Type": "application/json"},
        timeout=30
    )

    if resp.status_code == 200:
        token = resp.json().get("token")

        # Store in Databricks Secrets
        w = WorkspaceClient()
        w.secrets.put_secret(
            scope=SECRET_SCOPE,
            key=config["token_key"],
            string_value=token
        )

        print(f"  ✓ Token refreshed at {datetime.now().isoformat()}")
        print(f"    Valid for {TOKEN_VALIDITY // 3600} hours")
        print(f"    Stored in scope='{SECRET_SCOPE}', key='{config['token_key']}'")
    else:
        print(f"  ✗ Token refresh failed: {resp.status_code}")
        print(f"    {resp.text[:200]}")
        raise Exception(f"Token refresh failed for {cluster_name}")


# Refresh tokens for all clusters
for name, cfg in CLUSTERS.items():
    refresh_token(name, cfg)

print("\n✓ All tokens refreshed successfully.")
