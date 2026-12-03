"""Who callers are, kept so "by" fields can show a person's name (:class:`User`).

:func:`seen` records a caller's username and email from their token: written only when
new or changed, and remembered per process, so most requests don't touch the table.
"""

from __future__ import annotations

from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from src.models import User

# subject -> (username, email) as last recorded by this process.
_recorded: dict[str, tuple[str | None, str | None]] = {}


def seen(
    session: Session, subject: str, username: str | None, email: str | None
) -> None:
    """Record that ``subject`` is ``username`` / ``email`` (nothing to record: no-op)."""
    if not (username or email):
        return
    now = (username, email)
    if _recorded.get(subject) == now:
        return
    user = session.get(User, subject)
    if user is not None and (user.username, user.email) == now:
        _recorded[subject] = now
        return
    if user is None:
        session.add(User(subject=subject, username=username, email=email))
    else:
        user.username, user.email = username, email
    try:
        session.commit()
    except IntegrityError:  # another request recorded them first
        session.rollback()
        return
    _recorded[subject] = now


def forget() -> None:
    """Forget what this process recorded (tests, between databases)."""
    _recorded.clear()
