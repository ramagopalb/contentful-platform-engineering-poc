import pytest
from iac_platform import (
    TerraformModule, TerraformWorkspace, ModuleRegistry,
    TerragruntConfig, InfraStateTracker
)


def test_terraform_module_hcl_output():
    mod = TerraformModule(
        name="vpc",
        source="terraform-aws-modules/vpc/aws",
        version="3.14.0",
        inputs={"name": "prod-vpc", "enable_nat_gateway": True, "single_nat_gateway": False},
    )
    hcl = mod.to_hcl()
    assert 'module "vpc"' in hcl
    assert 'source  = "terraform-aws-modules/vpc/aws"' in hcl
    assert 'version = "3.14.0"' in hcl
    assert 'name = "prod-vpc"' in hcl
    assert "enable_nat_gateway = true" in hcl


def test_terraform_workspace_state_key():
    ws = TerraformWorkspace("api", "prod", "eu-west-1")
    assert ws.state_key == "prod/api/terraform.tfstate"


def test_terraform_workspace_backend_config():
    ws = TerraformWorkspace("app", "staging", "us-east-1")
    cfg = ws.backend_config()
    assert cfg["bucket"] == "tf-state-staging"
    assert cfg["region"] == "us-east-1"
    assert cfg["encrypt"] == "true"


def test_module_registry_register_and_get():
    registry = ModuleRegistry()
    mod = TerraformModule("eks", "terraform-aws-modules/eks/aws", "18.0.0")
    registry.register(mod)
    assert registry.get("eks") is mod
    assert "eks" in registry.list_modules()


def test_module_registry_search():
    registry = ModuleRegistry()
    registry.register(TerraformModule("eks-cluster", "source/eks", "1.0.0"))
    registry.register(TerraformModule("rds-postgres", "source/rds", "1.0.0"))
    results = registry.search("eks")
    assert len(results) == 1
    assert results[0].name == "eks-cluster"


def test_terragrunt_config_render():
    cfg = TerragruntConfig(
        root_include="root.hcl",
        locals={"env": "prod"},
        inputs={"cluster_name": "contentful-eks"},
        dependencies=["vpc"],
    )
    rendered = cfg.render()
    assert 'find_in_parent_folders("root.hcl")' in rendered
    assert 'env = "prod"' in rendered
    assert 'cluster_name = "contentful-eks"' in rendered
    assert 'dependency "vpc"' in rendered


def test_infra_state_tracker_apply():
    tracker = InfraStateTracker()
    diff = tracker.apply("prod", {"vpc": "10.0.0.0/16", "eks": "cluster-1"})
    assert "vpc" in diff["added"]
    assert "eks" in diff["added"]
    assert diff["removed"] == []


def test_infra_state_tracker_change_detection():
    tracker = InfraStateTracker()
    tracker.apply("prod", {"vpc": "10.0.0.0/16"})
    diff = tracker.apply("prod", {"vpc": "172.16.0.0/16"})
    assert "vpc" in diff["changed"]


def test_infra_state_tracker_checksum_changes():
    tracker = InfraStateTracker()
    tracker.apply("prod", {"vpc": "10.0.0.0/16"})
    cs1 = tracker.checksum("prod")
    tracker.apply("prod", {"vpc": "172.16.0.0/12"})
    cs2 = tracker.checksum("prod")
    assert cs1 != cs2


def test_terraform_module_no_inputs_hcl():
    mod = TerraformModule("simple", "hashicorp/null", "1.0.0")
    hcl = mod.to_hcl()
    assert 'module "simple"' in hcl
    assert 'source  = "hashicorp/null"' in hcl


def test_terraform_workspace_different_envs():
    ws_dev = TerraformWorkspace("api", "dev", "eu-west-1")
    ws_prod = TerraformWorkspace("api", "prod", "eu-west-1")
    assert ws_dev.state_key != ws_prod.state_key


def test_module_registry_empty_search():
    registry = ModuleRegistry()
    registry.register(TerraformModule("rds", "source/rds", "1.0.0"))
    results = registry.search("eks")
    assert results == []


def test_module_registry_multiple_matches():
    registry = ModuleRegistry()
    registry.register(TerraformModule("eks-workers", "source/eks-w", "1.0.0"))
    registry.register(TerraformModule("eks-control", "source/eks-c", "1.0.0"))
    registry.register(TerraformModule("rds", "source/rds", "1.0.0"))
    results = registry.search("eks")
    assert len(results) == 2


def test_infra_state_tracker_removal():
    tracker = InfraStateTracker()
    tracker.apply("prod", {"vpc": "10.0.0.0/16", "eks": "cluster-1"})
    diff = tracker.apply("prod", {"vpc": "10.0.0.0/16"})
    assert "eks" in diff["removed"]


def test_infra_state_tracker_stable_checksum():
    tracker = InfraStateTracker()
    tracker.apply("prod", {"vpc": "10.0.0.0/16"})
    cs1 = tracker.checksum("prod")
    cs2 = tracker.checksum("prod")
    assert cs1 == cs2


def test_terragrunt_config_no_dependencies():
    cfg = TerragruntConfig(
        root_include="root.hcl",
        locals={"env": "staging"},
        inputs={"name": "test"},
        dependencies=[],
    )
    rendered = cfg.render()
    assert "dependency" not in rendered
