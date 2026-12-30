from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal
from zoneinfo import ZoneInfo

TZ = ZoneInfo("Asia/Tashkent")

_ISO_SPACE_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
_EU_SPACE_RE = re.compile(r"^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}:\d{2}$")
_ISO_AWARE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$")
_DECIMAL_RE = re.compile(r"^-?\d+(?:[.,]\d+)?$")


def parse_sold_at(text: str) -> dt.datetime:
    if not isinstance(text, str):
        raise ValueError(f"invalid timestamp: {text!r}")
    value = text.strip()
    if _ISO_SPACE_RE.match(value):
        return dt.datetime.strptime(value, "%Y-%m-%d %H:%M:%S").replace(tzinfo=TZ)
    if _EU_SPACE_RE.match(value):
        return dt.datetime.strptime(value, "%d.%m.%Y %H:%M:%S").replace(tzinfo=TZ)
    if _ISO_AWARE_RE.match(value):
        return dt.datetime.fromisoformat(value).astimezone(TZ)
    raise ValueError(f"invalid timestamp: {text!r}")


def business_date_of(ts: dt.datetime) -> dt.date:
    local_ts = ts.replace(tzinfo=TZ) if ts.tzinfo is None else ts.astimezone(TZ)
    return (local_ts - dt.timedelta(hours=4)).date()


def parse_decimal(text: str) -> Decimal:
    if not isinstance(text, str) or not _DECIMAL_RE.match(text):
        raise ValueError(f"invalid decimal: {text!r}")
    return Decimal(text.replace(",", "."))


def parse_qty(text: str, unit: str) -> Decimal:
    if unit not in ("pcs", "kg"):
        raise ValueError(f"invalid unit: {unit!r}")
    value = parse_decimal(text)
    if value == 0:
        raise ValueError("qty cannot be zero")
    if unit == "pcs" and value != value.to_integral_value():
        raise ValueError(f"fractional qty for pcs: {text!r}")
    return value


def parse_price(text: str) -> Decimal:
    value = parse_decimal(text)
    if value <= 0:
        raise ValueError(f"price must be > 0: {text!r}")
    return value


def parse_discount(text: str) -> Decimal:
    if not isinstance(text, str):
        raise ValueError(f"invalid discount: {text!r}")
    if text == "":
        return Decimal("0")
    if text.endswith("%"):
        value = parse_decimal(text[:-1]) / Decimal("100")
    else:
        value = parse_decimal(text)
    if value < 0 or value >= 1:
        raise ValueError(f"discount out of range: {text!r}")
    return value
