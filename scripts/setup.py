#!/usr/bin/env python3
"""
Bootstraps the Polaris catalog against MinIO and creates a service principal
for the ingestion pipeline / Dremio to use. Run after `docker compose up -d`.
Pure stdlib -- no pip install required to run this script.
"""
import json
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_env(path):
    env = {}
    for line in Path(path).read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k] = v
    return env


ENV = load_env(ROOT / ".env")

POLARIS_URL = "http://localhost:8181"
# Iceberg REST *and* the management API are both served on 8181; 8182 is the
# Quarkus management interface and only exposes /q/health and /q/metrics.
POLARIS_MGMT_URL = "http://localhost:8181"
POLARIS_HEALTH_URL = "http://localhost:8182"
DREMIO_URL = "http://localhost:9047"

# Hostnames as seen from inside the compose network, which is what Dremio uses.
POLARIS_INTERNAL_URL = "http://polaris:8181"


def http(method, url, token=None, body=None, form=False, quiet_codes=(), auth=None):
    headers = {}
    data = None
    if body is not None:
        if form:
            data = body.encode()
            headers["Content-Type"] = "application/x-www-form-urlencoded"
        else:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if auth:
        # Dremio uses its own scheme ("_dremio<token>"), not Bearer.
        headers["Authorization"] = auth
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req) as resp:
            raw = resp.read()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        if e.code not in quiet_codes:
            detail = e.read().decode(errors="replace").strip()
            print(f"  !! {method} {url} -> {e.code} {e.reason}")
            if detail:
                print(f"     {detail}")
        raise


def http_ok_if_exists(method, url, **kwargs):
    """Same as http(), but treats 409 Conflict as success so reruns are safe."""
    try:
        return http(method, url, quiet_codes=(409,), **kwargs)
    except urllib.error.HTTPError as e:
        if e.code == 409:
            print("  already exists, continuing...")
            return {}
        raise


def wait_for_polaris():
    print("Waiting for Polaris...")
    for _ in range(60):
        try:
            urllib.request.urlopen(f"{POLARIS_HEALTH_URL}/q/health", timeout=2)
            return
        except (urllib.error.URLError, ConnectionError):
            time.sleep(2)
    raise SystemExit("Polaris did not become healthy in time.")


def wait_for_dremio():
    print("Waiting for Dremio...")
    for _ in range(90):
        try:
            urllib.request.urlopen(f"{DREMIO_URL}/apiv2/server_status", timeout=2)
            return True
        except urllib.error.HTTPError:
            return True  # responding at all is good enough
        except (urllib.error.URLError, ConnectionError):
            time.sleep(2)
    print("  Dremio did not come up; skipping Dremio setup.")
    return False


def dremio_accept_eula():
    """Enterprise builds refuse the firstuser bootstrap until the EULA is accepted.

    OSS has no EULA gate and returns 404 here, which is fine to ignore.
    """
    try:
        http("POST", f"{DREMIO_URL}/apiv2/eula/accept", quiet_codes=(404,))
        print("  accepted EULA")
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise


def dremio_token():
    """Bootstrap the first admin user, or log in if one already exists."""
    user = ENV["DREMIO_ADMIN_USER"]
    password = ENV["DREMIO_ADMIN_PASSWORD"]
    dremio_accept_eula()
    try:
        http("PUT", f"{DREMIO_URL}/apiv2/bootstrap/firstuser",
             auth="_dremionull",
             body={
                 "userName": user,
                 "firstName": "Admin",
                 "lastName": "User",
                 "email": f"{user}@example.com",
                 "createdAt": int(time.time() * 1000),
                 "password": password,
             },
             quiet_codes=(400, 403))
        print(f"  bootstrapped admin '{user}'")
    except urllib.error.HTTPError as e:
        # 400 = a user already exists; 403 = EULA gate (already handled above).
        if e.code not in (400, 403):
            raise
        print(f"  admin '{user}' already exists, logging in...")

    resp = http("POST", f"{DREMIO_URL}/apiv2/login",
                body={"userName": user, "password": password})
    return resp["token"]


def dremio_source_type_supported(token, wanted):
    types = http("GET", f"{DREMIO_URL}/api/v3/source/type", auth=f"_dremio{token}")
    return any(t.get("sourceType") == wanted for t in types.get("data", []))


def setup_dremio(catalog_name, client_id, client_secret):
    if not wait_for_dremio():
        return
    token = dremio_token()

    source_type = "RESTCATALOG"
    if not dremio_source_type_supported(token, source_type):
        print()
        print(f"  NOTE: this Dremio build does not register the '{source_type}' source type,")
        print("        so Polaris cannot be attached automatically. The registration lives in")
        print("        dremio-ee-icebergcatalog-plugin.jar, which ships only in Enterprise")
        print("        builds. Set DREMIO_IMAGE to an Enterprise image and rerun:")
        print("          DREMIO_IMAGE=quay.io/dremio/dremio-enterprise-jdk21:26.1.9")
        print("        Everything else (Polaris, MinIO, ingestion) is fully set up.")
        return

    source_name = ENV["DREMIO_SOURCE_NAME"]
    config = {
        "restEndpointUri": f"{POLARIS_INTERNAL_URL}/api/catalog",
        "allowedNamespaces": [],
        "isRecursiveAllowedNamespaces": True,
        # The catalog is configured stsUnavailable=true, so Polaris has no scoped
        # credentials to vend. Leaving this on makes every query fail with
        # "Credential vending was requested ... but no credentials are available".
        # Dremio talks to MinIO with the static keys below instead.
        "isUsingVendedCredentials": False,
        "propertyList": [
            {"name": "warehouse", "value": catalog_name},
            {"name": "scope", "value": "PRINCIPAL_ROLE:ALL"},
            {"name": "oauth2-server-uri",
             "value": f"{POLARIS_INTERNAL_URL}/api/catalog/v1/oauth/tokens"},
            # Dremio's storage layer reads Hadoop S3A keys, not Iceberg's s3.* ones.
            # It is inside the compose network, so it uses the container hostname.
            {"name": "fs.s3a.endpoint", "value": "minio:9000"},
            {"name": "fs.s3a.path.style.access", "value": "true"},
            {"name": "fs.s3a.connection.ssl.enabled", "value": "false"},
            {"name": "fs.s3a.access.key", "value": ENV["MINIO_ROOT_USER"]},
            {"name": "dremio.s3.compat", "value": "true"},
            # Must name exactly one provider. Left unset, Dremio is handed the
            # default S3A provider *chain* and rejects it with "Invalid
            # AWSCredentialsProvider provided".
            {"name": "fs.s3a.aws.credentials.provider",
             "value": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"},
        ],
        "secretPropertyList": [
            {"name": "credential", "value": f"{client_id}:{client_secret}"},
            {"name": "fs.s3a.secret.key", "value": ENV["MINIO_ROOT_PASSWORD"]},
        ],
    }

    # Look the source up in the root listing rather than via /by-path or /catalog/{id}:
    # both of those try to *connect* to the source and return 400 when it is broken,
    # which is exactly the case we need to repair (stale credentials after a rerun).
    # The root listing returns id and tag without touching it.
    existing = next(
        (c for c in http("GET", f"{DREMIO_URL}/api/v3/catalog",
                         auth=f"_dremio{token}").get("data", [])
         if c.get("path") == [source_name]),
        None,
    )

    if existing:
        # Every run reissues the Polaris client secret, so an existing source is
        # still holding a secret that no longer works. Push the new one.
        print(f"Updating Dremio source '{source_name}' with reissued credentials...")
        http("PUT", f"{DREMIO_URL}/api/v3/catalog/{existing['id']}", auth=f"_dremio{token}", body={
            "entityType": "source",
            "id": existing["id"],
            "tag": existing["tag"],
            "name": source_name,
            "type": source_type,
            "config": config,
        })
        print(f"  source '{source_name}' updated")
    else:
        print(f"Registering Polaris as Dremio source '{source_name}'...")
        http("POST", f"{DREMIO_URL}/api/v3/catalog", auth=f"_dremio{token}", body={
            "entityType": "source",
            "name": source_name,
            "type": source_type,
            "config": config,
        })
        print(f"  source '{source_name}' created")


def main():
    wait_for_polaris()

    print("Obtaining root token...")
    form_body = (
        f"grant_type=client_credentials"
        f"&client_id={ENV['POLARIS_ROOT_CLIENT_ID']}"
        f"&client_secret={ENV['POLARIS_ROOT_CLIENT_SECRET']}"
        f"&scope=PRINCIPAL_ROLE:ALL"
    )
    token_resp = http("POST", f"{POLARIS_URL}/api/catalog/v1/oauth/tokens", body=form_body, form=True)
    token = token_resp["access_token"]

    catalog_name = ENV["POLARIS_CATALOG_NAME"]
    bucket = ENV["MINIO_BUCKET"]

    # Deliberately no "s3.endpoint" here: Polaris hands catalog properties to clients
    # as config overrides, and clients live in two different networks — pyiceberg runs
    # on the host (localhost:9000) while Dremio runs inside compose (minio:9000). One
    # shared value cannot satisfy both, so each client sets its own endpoint and
    # Polaris uses endpointInternal for its own access.
    catalog_properties = {
        "default-base-location": f"s3://{bucket}/",
        "s3.path-style-access": "true",
        "s3.region": "us-east-1",
    }
    storage_config = {
        "storageType": "S3",
        "allowedLocations": [f"s3://{bucket}/"],
        # MinIO has no STS, so Polaris cannot vend sub-scoped credentials. Without
        # this, every table write fails with "StsException: The security token
        # included in the request is invalid". Clients then use their own S3
        # credentials, which is why ingest.py passes MinIO keys directly.
        "stsUnavailable": True,
        # endpointInternal is what Polaris itself uses to reach MinIO. The
        # client-facing "endpoint" is intentionally left unset — see the note on
        # catalog_properties above.
        "endpointInternal": "http://minio:9000",
        # Defaults to false, which makes the S3 client resolve the bucket as a
        # subdomain ("warehouse.minio") and fail with UnknownHostException.
        "pathStyleAccess": True,
    }

    print(f"Creating catalog '{catalog_name}' backed by MinIO bucket '{bucket}'...")
    catalog_existed = False
    try:
        http("POST", f"{POLARIS_MGMT_URL}/api/management/v1/catalogs", token=token, body={
            "catalog": {
                "name": catalog_name,
                "type": "INTERNAL",
                "properties": catalog_properties,
                "storageConfigInfo": storage_config,
            }
        }, quiet_codes=(409,))
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise
        catalog_existed = True
        print("  already exists, continuing...")

    if catalog_existed:
        # Make sure its storage config is current — an older run may have created
        # it without stsUnavailable.
        current = http("GET", f"{POLARIS_MGMT_URL}/api/management/v1/catalogs/{catalog_name}",
                       token=token)
        http("PUT", f"{POLARIS_MGMT_URL}/api/management/v1/catalogs/{catalog_name}",
             token=token, body={
                 "currentEntityVersion": current["entityVersion"],
                 "properties": catalog_properties,
                 "storageConfigInfo": storage_config,
             })
        print("  storage config refreshed")

    principal_name = ENV["POLARIS_PRINCIPAL_NAME"]
    role_name = ENV["POLARIS_ROLE_NAME"]

    # The client secret is only ever returned at creation time, so a rerun has to
    # drop and recreate the principal to hand back usable credentials.
    print(f"Creating principal '{principal_name}'...")
    try:
        principal_resp = http("POST", f"{POLARIS_MGMT_URL}/api/management/v1/principals",
                              token=token, body={"principal": {"name": principal_name}},
                              quiet_codes=(409,))
    except urllib.error.HTTPError as e:
        if e.code != 409:
            raise
        print("  principal exists; recreating it to reissue credentials...")
        http("DELETE", f"{POLARIS_MGMT_URL}/api/management/v1/principals/{principal_name}", token=token)
        principal_resp = http("POST", f"{POLARIS_MGMT_URL}/api/management/v1/principals",
                              token=token, body={"principal": {"name": principal_name}})
    client_id = principal_resp["credentials"]["clientId"]
    client_secret = principal_resp["credentials"]["clientSecret"]

    print(f"Creating principal role '{role_name}' and binding...")
    http_ok_if_exists("POST", f"{POLARIS_MGMT_URL}/api/management/v1/principal-roles", token=token, body={
        "principalRole": {"name": role_name}
    })
    http("PUT", f"{POLARIS_MGMT_URL}/api/management/v1/principals/{principal_name}/principal-roles",
         token=token, body={"principalRole": {"name": role_name}})

    http_ok_if_exists("POST", f"{POLARIS_MGMT_URL}/api/management/v1/catalogs/{catalog_name}/catalog-roles",
                      token=token, body={"catalogRole": {"name": "ingest-catalog-role"}})
    http("PUT",
         f"{POLARIS_MGMT_URL}/api/management/v1/catalogs/{catalog_name}/catalog-roles/ingest-catalog-role/grants",
         token=token, body={"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}})
    # Assigning a catalog role to a principal role is nested under the *principal
    # role*, not under the catalog.
    http("PUT",
         f"{POLARIS_MGMT_URL}/api/management/v1/principal-roles/{role_name}/catalog-roles/{catalog_name}",
         token=token, body={"catalogRole": {"name": "ingest-catalog-role"}})

    creds_path = ROOT / "scripts" / ".principal-credentials.env"
    creds_path.write_text(
        f"POLARIS_CLIENT_ID={client_id}\nPOLARIS_CLIENT_SECRET={client_secret}\n"
    )

    print(f"Principal credentials written to {creds_path}")
    print(f"  client_id:     {client_id}")
    print(f"  client_secret: {client_secret}")

    print()
    setup_dremio(catalog_name, client_id, client_secret)

    print()
    print("Done.")
    print(f"  Dremio UI:  {DREMIO_URL}  ({ENV['DREMIO_ADMIN_USER']}/{ENV['DREMIO_ADMIN_PASSWORD']})")
    print(f"  Polaris:    {POLARIS_URL}/api/catalog  (warehouse={catalog_name})")


if __name__ == "__main__":
    main()
