"""
IaC Platform Module — Contentful Data Platform POC
Terraform/Terragrunt infrastructure management, module registry, workspace management.
"""
from __future__ import annotations
import json
import hashlib
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class TerraformModule:
    name: str
    source: str
    version: str
    inputs: Dict[str, Any] = field(default_factory=dict)

    def to_hcl(self) -> str:
        lines = [f'module "{self.name}" {{']
        lines.append(f'  source  = "{self.source}"')
        lines.append(f'  version = "{self.version}"')
        for k, v in self.inputs.items():
            if isinstance(v, str):
                lines.append(f'  {k} = "{v}"')
            elif isinstance(v, bool):
                lines.append(f'  {k} = {str(v).lower()}')
            else:
                lines.append(f'  {k} = {v}')
        lines.append("}")
        return "\n".join(lines)


@dataclass
class TerraformWorkspace:
    name: str
    environment: str
    region: str
    state_backend: str = "s3"
    variables: Dict[str, Any] = field(default_factory=dict)

    @property
    def state_key(self) -> str:
        return f"{self.environment}/{self.name}/terraform.tfstate"

    def backend_config(self) -> Dict[str, str]:
        return {
            "bucket": f"tf-state-{self.environment}",
            "key": self.state_key,
            "region": self.region,
            "encrypt": "true",
        }


class ModuleRegistry:
    """In-memory Terraform module registry."""

    def __init__(self):
        self._modules: Dict[str, TerraformModule] = {}

    def register(self, module: TerraformModule) -> None:
        self._modules[module.name] = module

    def get(self, name: str) -> Optional[TerraformModule]:
        return self._modules.get(name)

    def list_modules(self) -> List[str]:
        return sorted(self._modules.keys())

    def search(self, query: str) -> List[TerraformModule]:
        return [m for m in self._modules.values() if query.lower() in m.name.lower()]


@dataclass
class TerragruntConfig:
    """Represents a Terragrunt configuration for DRY infrastructure."""

    root_include: str
    locals: Dict[str, Any] = field(default_factory=dict)
    inputs: Dict[str, Any] = field(default_factory=dict)
    dependencies: List[str] = field(default_factory=list)

    def render(self) -> str:
        lines = [
            f'include "root" {{',
            f'  path = find_in_parent_folders("{self.root_include}")',
            "}",
            "",
        ]
        if self.locals:
            lines.append("locals {")
            for k, v in self.locals.items():
                lines.append(f'  {k} = "{v}"')
            lines.append("}")
            lines.append("")
        for dep in self.dependencies:
            lines.append(f'dependency "{dep}" {{')
            lines.append(f'  config_path = "../{dep}"')
            lines.append("}")
            lines.append("")
        if self.inputs:
            lines.append("inputs = {")
            for k, v in self.inputs.items():
                if isinstance(v, str):
                    lines.append(f'  {k} = "{v}"')
                else:
                    lines.append(f'  {k} = {v}')
            lines.append("}")
        return "\n".join(lines)


class InfraStateTracker:
    """Tracks simulated Terraform state changes."""

    def __init__(self):
        self._state: Dict[str, Any] = {}

    def apply(self, workspace: str, resources: Dict[str, Any]) -> Dict[str, Any]:
        prev = dict(self._state.get(workspace, {}))
        self._state[workspace] = dict(resources)
        added = [k for k in resources if k not in prev]
        removed = [k for k in prev if k not in resources]
        changed = [k for k in resources if k in prev and resources[k] != prev[k]]
        return {"added": added, "removed": removed, "changed": changed}

    def get_state(self, workspace: str) -> Dict[str, Any]:
        return dict(self._state.get(workspace, {}))

    def checksum(self, workspace: str) -> str:
        data = json.dumps(self._state.get(workspace, {}), sort_keys=True)
        return hashlib.md5(data.encode()).hexdigest()
