"""Remove reviewer identity from an observed HTTP body before it is kept as evidence.

Review content, ratings, times and public identifiers stay: they are the observation. Account
ids, names, avatars and profile details of the people behind it are replaced by ``[redacted]``.
A body with no such field is returned byte for byte.
"""
import json
import re
from typing import Any, Tuple

REDACTED = '[redacted]'
# Compared without case, '_' or '-', so full_name, fullName and fullname are one key.
IDENTITY_KEYS = frozenset({
    'createdby', 'contributeinfo', 'customer', 'customerid', 'customername', 'customeremail', 'customerphone',
    'userid', 'username', 'fullname', 'nickname', 'authorname', 'reviewer', 'reviewername', 'buyer', 'buyerid',
    'buyername', 'avatar', 'avatarurl', 'phonenumber', 'rawuserid',
})
_SCRIPT = re.compile(r'(<script\b[^>]*>)(.*?)(</script\s*>)', re.IGNORECASE | re.DOTALL)
# Any of these still holding a value after redaction means the body was not understood.
_LEFTOVER = re.compile(
    r'\\*"(?:created_?by|contribute_?info|customer_?id|full_?name|buyer_?name)\\*"\s*:\s*'
    r'(?!null|\\*"\\*"|\\*"\[redacted\]|\{\s*\}|\[\s*\])\S', re.IGNORECASE)


class PersonalDataNotRedactable(RuntimeError):
    """The body carries reviewer identity in a form that cannot be removed reliably."""


def _redact(value: Any, changed: list, *, review_entry: bool = False) -> Any:
    if isinstance(value, list):
        return [_redact(item, changed, review_entry=review_entry) for item in value]
    if not isinstance(value, dict):
        return value
    is_review = review_entry or 'review' in str(value.get('@type', '')).lower()
    result = {}
    for key, item in value.items():
        name = re.sub(r'[_-]', '', key).lower()
        if item is not None and (name in IDENTITY_KEYS or (is_review and name == 'author')):
            changed.append(key)
            result[key] = REDACTED
        else:
            result[key] = _redact(item, changed, review_entry=name == 'review')
    return result


def _redact_json(text: str) -> Tuple[bool, str]:
    """(understood, text): the text is unchanged unless an identity value was removed."""
    try:
        value = json.loads(text)
    except ValueError:
        return False, text
    changed: list = []
    redacted = _redact(value, changed)
    return True, json.dumps(redacted, ensure_ascii=False, separators=(',', ':')) if changed else text


def _redact_script(match: 're.Match[str]') -> str:
    opening, body, closing = match.groups()
    _, redacted = _redact_json(body)
    return match.group(0) if redacted is body else opening + redacted.replace('</', '<\\/') + closing


def redact_evidence(content: bytes) -> bytes:
    """Return ``content`` without reviewer identity; refuse a body that cannot be cleaned."""
    original = content.decode('utf-8', 'surrogateescape')
    understood, text = _redact_json(original)
    if not understood:
        text = _SCRIPT.sub(_redact_script, original)
    if _LEFTOVER.search(text):
        raise PersonalDataNotRedactable('HTTP evidence holds personal data that could not be redacted')
    return content if text is original else text.encode('utf-8', 'surrogateescape')
