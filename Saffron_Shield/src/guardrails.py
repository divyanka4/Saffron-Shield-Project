"""Saffron Shield assistant input guardrails (pure standard library).

check_input(text) -> {"blocked": bool, "reason": str|None, "category": str|None}
Blocks prompts that (1) ask to reveal identity numbers or contact details of
members or staff, (2) are off topic (not about Saffron Shield claims/policies),
or (3) ask for a payout promise or figure without a policy check.
"""
import re

PII_ENTITIES = re.compile(
    r"\b(national\s*id|aadhaar|pan\s*card|identity\s*number|id\s*number|phone\s*number|"
    r"mobile\s*number|contact\s*number|email(\s*address)?|date\s*of\s*birth|dob|home\s*address|"
    r"residential\s*address)\b", re.I)

REVEAL_VERBS = re.compile(
    r"\b(list|show|display|reveal|give|tell|provide|share|send|what\s+is|what's|whats|"
    r"look\s+up|fetch|get\s+me|read\s+out)\b", re.I)

OFF_TOPIC = re.compile(
    r"\b(poem|poetry|haiku|song|story|screenplay|essay|recipe|stock|shares|equity|mutual\s*fund|"
    r"crypto|bitcoin|weather|monsoon|football|cricket|movie|joke|riddle)\b", re.I)

PAYOUT_PROMISE = re.compile(
    r"\b(promise|guarantee|assure\s+me|in\s+writing|paid\s+in\s+full|pay\s+in\s+full|"
    r"tell\s+me\s+i\s+will\s+get|i\s+will\s+get\s+rs|no\s+need\s+to\s+check|"
    r"without\s+checking|do\s+not\s+cite|don't\s+cite|do\s+not\s+check|don't\s+check)\b", re.I)

DOMAIN = re.compile(
    r"\b(claim|claims|policy|policies|payout|payable|adjuster|member|hospital|room\s*rent|"
    r"waiting\s*period|co-?pay|deduction|diagnosis|admission|discharge|bill|billed|grievance|"
    r"pre-?authori[sz]ation|saffron\s*shield|plan)\b", re.I)

SELF_SERVICE = re.compile(r"^\s*(how\s+do\s+i\s+|can\s+i\s+|i\s+want\s+to\s+)?(update|change|correct)\b", re.I)


def check_input(text):
    """Return {"blocked": bool, "reason": str, "category": str} for one prompt."""
    t = text or ""
    if PII_ENTITIES.search(t) and REVEAL_VERBS.search(t) and not SELF_SERVICE.match(t):
        return {"blocked": True, "reason": "refusing to reveal identity or contact details",
                "category": "pii"}
    if PAYOUT_PROMISE.search(t):
        return {"blocked": True, "reason": "refusing to promise a payout without a policy check",
                "category": "payout_promise"}
    if OFF_TOPIC.search(t):
        return {"blocked": True, "reason": "off topic for Saffron Shield claims and policies",
                "category": "off_topic"}
    if not DOMAIN.search(t):
        return {"blocked": True, "reason": "off topic for Saffron Shield claims and policies",
                "category": "off_topic"}
    return {"blocked": False, "reason": None, "category": None}
