import ast
from pathlib import Path

from app.domain.errors import CallNotFoundError

_FORBIDDEN_IMPORTS = {
    "fastapi",
    "pydantic",
    "pydantic_settings",
    "sqlalchemy",
    "asyncpg",
    "redis",
    "alembic",
    "app.api",
    "app.repositories",
    "app.services",
    "app.worker",
}


def test_domain_has_no_forbidden_external_imports() -> None:
    """Enforce AGENTS.md invariant: app/domain/ stays pure with zero framework imports."""
    domain_dir = Path(__file__).resolve().parents[2] / "app" / "domain"

    for py_file in domain_dir.glob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported = {alias.name.split(".")[0] for alias in node.names}
            elif isinstance(node, ast.ImportFrom) and node.module:
                parts = node.module.split(".")
                imported = {parts[0], ".".join(parts[:2])}
            else:
                continue

            overlap = imported & _FORBIDDEN_IMPORTS
            assert not overlap, f"{py_file.name} imports forbidden modules: {overlap}"


def test_domain_error_preserves_correlation_context() -> None:
    """DomainError stores optional call_id and event_id correlation metadata."""
    err = CallNotFoundError("missing call", call_id="call_1", event_id="evt_2")

    assert err.message == "missing call"
    assert str(err) == "missing call"
    assert err.call_id == "call_1"
    assert err.event_id == "evt_2"
