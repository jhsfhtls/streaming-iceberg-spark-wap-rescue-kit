"""ClientPathShield enforcing POP_T_154 Stateless IP Shield isolation."""

from __future__ import annotations

from pathlib import Path

PUBLIC_REPO_PREFIXES = (
    "core",
    "core-worktrees",
    "streaming-iceberg-spark-wap-rescue-kit",
    "streaming-iceberg-spark-wap-rescue-kit-worktrees",
)


class ClientPathShieldError(PermissionError):
    """Raised when a target path violates POP_T_154 isolation boundaries."""


def default_state_root() -> Path:
    """Return the isolated local runtime state directory (~/.sis-kit)."""
    return Path.home() / ".sis-kit"


class ClientPathShield:
    """Validates warehouse, fixture, and client deliverable paths against POP_T_154."""

    def __init__(
        self,
        *,
        state_root: Path | None = None,
        operations_root: Path | None = None,
        repo_root: Path | None = None,
    ) -> None:
        self.state_root = (state_root or default_state_root()).resolve()
        self.repo_root = (repo_root or Path(__file__).resolve().parents[3]).resolve()
        gitops_parent = self.repo_root.parent
        # If running inside a worktree (<repo>-worktrees/<branch>), step up to GitOps root.
        if gitops_parent.name.endswith("-worktrees"):
            gitops_parent = gitops_parent.parent
        self.operations_root = (operations_root or (gitops_parent / "operations")).resolve()

    def _is_within(self, candidate: Path, root: Path) -> bool:
        try:
            candidate.relative_to(root)
            return True
        except ValueError:
            return False

    def _touches_public_repo(self, resolved: Path) -> bool:
        if self._is_within(resolved, self.repo_root):
            return True
        return any(part in PUBLIC_REPO_PREFIXES for part in resolved.parts)

    def _is_valid_operations_client_path(self, resolved: Path) -> bool:
        clientes_dir = (self.operations_root / "Clientes").resolve()
        if not self._is_within(resolved, clientes_dir):
            return False
        rel = resolved.relative_to(clientes_dir)
        # Must target inside a named client subdirectory, not Clientes/ itself.
        return len(rel.parts) >= 2

    def validate_output_path(
        self,
        target_path: Path | str,
        *,
        allow_operations_client: bool = True,
    ) -> Path:
        """Resolve and authorize an output path; raise ClientPathShieldError on violation."""
        raw = Path(target_path)
        if any(part == ".." for part in raw.parts):
            raise ClientPathShieldError(
                f"Path traversal ('..') is forbidden by ClientPathShield: {target_path}"
            )

        resolved = raw.resolve()
        if self._touches_public_repo(resolved):
            raise ClientPathShieldError(
                f"Writing runtime or client data inside a public repo is forbidden: {resolved}"
            )

        if self._is_within(resolved, self.state_root):
            return resolved

        if allow_operations_client and self._is_valid_operations_client_path(resolved):
            return resolved

        raise ClientPathShieldError(
            f"Path '{resolved}' is outside allowed state_root '{self.state_root}' "
            "and operations/Clientes/<Cliente>/"
        )
