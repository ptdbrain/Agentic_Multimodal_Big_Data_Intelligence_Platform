"""Ingest-time PII anonymization and user ID hashing utilities.

Ensures raw user/customer identifiers and unnecessary PII fields are hashed
or stripped immediately at the ingestion boundary (Crawler, FileLoader,
and Stage 1 Ingest) before entering Kafka or Bronze storage.

Ids are short numbers, so a hash is only private while its key is. The key comes from the
``PII_HASH_KEY`` environment variable and has no default: without it a raw id can be removed,
never hashed.
"""
import hashlib
import hmac
import os
import re
from typing import Any, Dict, List, Optional

_ANON_PATTERN = re.compile(r"^anon_[0-9a-f]{16}$")
_MIN_KEY_LENGTH = 32

_RAW_PII_FIELDS = (
    "customer_id",
    "customer_name",
    "user_name",
    "username",
    "author_name",
    "created_by",
    "email",
    "customer_email",
    "phone",
    "phone_number",
    "raw_user_id",
)


def is_anonymized_user_id(value: Any) -> bool:
    """Returns True if the value is already a canonical anonymized user_id or redacted token."""
    if not isinstance(value, str):
        return False
    return value == "anon_redacted" or bool(_ANON_PATTERN.match(value))


class IdentityKeyMissing(RuntimeError):
    """A raw identifier was to be hashed without a usable private key."""


def _identity_key() -> bytes:
    import config.settings  # noqa: F401  # loads .env into the environment
    key = os.environ.get("PII_HASH_KEY", "").strip()
    if len(key) < _MIN_KEY_LENGTH:
        raise IdentityKeyMissing(
            f"PII_HASH_KEY must be a private value of at least {_MIN_KEY_LENGTH} characters to hash raw "
            "identifiers; otherwise remove them (remove_user_id=True)"
        )
    return key.encode("utf-8")


def identity_key_configured() -> bool:
    """Whether hashing raw identifiers is available in this runtime."""
    try:
        _identity_key()
    except IdentityKeyMissing:
        return False
    return True


def anonymize_user_id(
    raw_uid: Optional[Any],
    remove: bool = False,
) -> str:
    """Deterministically hashes a raw user/customer ID into `anon_<16-hex HMAC-SHA256>`
    or returns `anon_redacted` when `remove=True` or the input is empty.

    Idempotent: already-anonymized IDs (`anon_<16-hex>`) are returned unchanged.
    """
    if remove or raw_uid is None:
        return "anon_redacted"
    uid_str = str(raw_uid).strip()
    if not uid_str or uid_str.lower() in ("none", "null", "nan", ""):
        return "anon_redacted"
    if is_anonymized_user_id(uid_str):
        return uid_str
    digest = hmac.new(_identity_key(), uid_str.encode("utf-8"), hashlib.sha256).hexdigest()[:16]
    return f"anon_{digest}"


def sanitize_record_pii(
    record: Dict[str, Any],
    remove_user_id: bool = False,
    hash_raw_ids: bool = True,
) -> Dict[str, Any]:
    """Sanitizes a single ingested record by stripping unnecessary PII fields
    and hashing/redacting `user_id` at the ingestion boundary.

    Diagnostic copies (quarantine, lineage) pass `hash_raw_ids=False`: an id that is
    not yet a pseudonym is removed there instead of hashed.
    """
    if not isinstance(record, dict):
        return record

    cleaned = dict(record)
    raw_uid = cleaned.get("user_id")
    if raw_uid is None and "customer_id" in cleaned:
        raw_uid = cleaned.get("customer_id")

    for field in _RAW_PII_FIELDS:
        cleaned.pop(field, None)

    is_review_record = (
        "review_id" in cleaned
        or "review_text" in cleaned
        or "user_id" in record
        or "customer_id" in record
    )
    if is_review_record:
        remove = remove_user_id or not (hash_raw_ids or is_anonymized_user_id(raw_uid))
        cleaned["user_id"] = anonymize_user_id(raw_uid, remove=remove)
    else:
        cleaned.pop("user_id", None)

    return cleaned


def sanitize_records_pii(
    records: List[Dict[str, Any]],
    remove_user_id: bool = False,
) -> List[Dict[str, Any]]:
    """Sanitizes a batch of ingested records at the ingestion boundary."""
    return [
        sanitize_record_pii(rec, remove_user_id=remove_user_id)
        for rec in records
    ]
