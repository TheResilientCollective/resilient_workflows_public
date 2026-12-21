"""Manual archival of review-only public Shield staging drafts; never deliver."""
import hashlib
import json
from datetime import date
import requests
from dagster import asset

DRAFT_URL = "https://shield-modernist-design-preview-staging.up.railway.app/api/shield/brief-draft"
MAX_BYTES = 4_000_000

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()

def sha(value):
    return hashlib.sha256(canonical(value)).hexdigest()

def archive_key(draft):
    if (draft.get("schema_version") != 1 or draft.get("region") != "san-diego"
        or draft.get("publication_status") != "draft_review_required"
        or draft.get("delivery_enabled") is not False):
        raise ValueError("only review-required San Diego drafts accepted")
    day = date.fromisoformat(draft["local_date"]).isoformat()
    content = {"evidence": draft["evidence"], "reporting": draft["reporting"]}
    if draft["evidence_sha256"] != sha(content):
        raise ValueError("evidence hash mismatch")
    body = {k:v for k,v in draft.items() if k != "draft_sha256"}
    digest = sha(body)
    if draft["draft_sha256"] != digest:
        raise ValueError("draft hash mismatch")
    return f"pilots/shield/daily-brief/v1/{day}/{digest}.json"

@asset(group_name="health", key_prefix="sandiego", required_resource_keys={"s3"})
def shield_brief_draft_archive(context):
    """Manual staging pilot: no automation condition, no email or Slack."""
    with requests.get(DRAFT_URL, timeout=(5,35), stream=True, allow_redirects=False) as response:
        if response.status_code != 200:
            raise ValueError("staging draft unavailable")
        raw = bytearray()
        for chunk in response.iter_content(chunk_size=65536):
            raw.extend(chunk)
            if len(raw)>MAX_BYTES:
                raise ValueError("draft exceeds size limit")
    draft = json.loads(raw)
    key = archive_key(draft)
    context.resources.s3.putFile(data=canonical(draft), path=key, content_type="application/json")
    return {"key": key, "draft_sha256": draft["draft_sha256"], "publication_status": "draft_review_required"}
