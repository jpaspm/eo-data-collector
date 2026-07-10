# Coding Standards

- Target Python 3.12; use type hints for public APIs and `from __future__` only when compatibility requires it.
- Keep dependencies directed inward: adapters may depend on contracts, not the reverse.
- Use `@dataclass(frozen=True, slots=True)` for value objects.
- Constructor-inject collaborators; never create external clients inside domain code.
- Raise framework-specific exceptions for expected failures and log actionable context without sensitive values.
- Unit tests must isolate AWS and network concerns with fakes or mocks.
- Run `pytest`, `ruff check .`, and `mypy .` before review.
- Add tests with every behavioral change and keep public interfaces documented.
