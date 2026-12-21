"""Display helpers for the health templates."""

from django.template import Library

from ..charts import german

register = Library()


@register.filter
def grouped(value: int) -> str:
    """1004 becomes 1.004, so totals do not read like years."""
    return german(f"{value:,}")
