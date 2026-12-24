import hashlib
import hmac
import secrets

KEY_PREFIX = "agf_live_"


def generate_virtual_key() -> tuple[str, str, str]:
    raw_secret = secrets.token_urlsafe(32)
    plaintext = f"{KEY_PREFIX}{raw_secret}"
    prefix = plaintext[:16]
    key_hash = hash_virtual_key(plaintext)
    return plaintext, prefix, key_hash


def hash_virtual_key(plaintext: str) -> str:
    return hashlib.sha256(plaintext.encode("utf-8")).hexdigest()


def verify_master_key(provided: str | None, expected: str) -> bool:
    if not provided:
        return False
    return hmac.compare_digest(provided, expected)
