//! Pure mapping from REAPI v2.2 `Platform.properties` to CloudBuild `RouteConstraints`.

use cloudbuild_protocol::{
    ArchKind, CapabilityTag, FallbackPolicy, NodeId, OsKind, RouteConstraints,
};

use crate::proto::build::bazel::remote::execution::v2::Platform;

/// Map REAPI `Action.platform` (with fallback to `Command.platform`) onto CloudBuild
/// [`RouteConstraints`], inheriting unset fields from `defaults`.
pub fn platform_to_route_constraints(
    action_platform: Option<&Platform>,
    command_platform: Option<&Platform>,
    defaults: &RouteConstraints,
) -> RouteConstraints {
    let mut out = defaults.clone();

    // Per REAPI v2.2, `Action.platform` takes precedence over `Command.platform` when non-empty.
    let platform = action_platform
        .filter(|p| !p.properties.is_empty())
        .or_else(|| command_platform.filter(|p| !p.properties.is_empty()));

    let Some(platform) = platform else {
        return out;
    };

    for prop in &platform.properties {
        let key = prop.name.trim().to_ascii_lowercase();
        let val = prop.value.trim();
        if val.is_empty() {
            continue;
        }
        match key.as_str() {
            "osfamily" | "os" | "cloudbuild:os" | "cloudbuild.os" => {
                if let Some(os) = parse_os(val) {
                    out.os = Some(os);
                }
            }
            "isa" | "arch" | "cpu-arch" | "cloudbuild:arch" | "cloudbuild.arch" => {
                if let Some(arch) = parse_arch(val) {
                    out.arch = Some(arch);
                }
            }
            "gpu" | "cloudbuild:gpu" | "cloudbuild.gpu" => {
                if matches!(val.to_ascii_lowercase().as_str(), "true" | "1" | "yes") {
                    out.gpu = true;
                }
            }
            "cloudbuild:require" | "cloudbuild.require" | "cloudbuild:tag" | "cloudbuild.tag"
            | "tag" | "tags" => {
                for raw in val.split(',') {
                    if let Ok(tag) = CapabilityTag::parse(raw)
                        && !out.require_tags.contains(&tag)
                    {
                        out.require_tags.push(tag);
                    }
                }
            }
            "cloudbuild:node" | "cloudbuild.node" => {
                if let Ok(node) = NodeId::parse(val) {
                    out.node = Some(node);
                }
            }
            "cloudbuild:min-ram-mb" | "cloudbuild.min-ram-mb" => {
                if let Ok(ram) = val.parse::<u64>() {
                    out.min_memory_mb = Some(ram);
                }
            }
            "cloudbuild:fallback" | "cloudbuild.fallback" => {
                match val.to_ascii_lowercase().as_str() {
                    "none" | "mesh-only" | "disabled" => out.fallback = FallbackPolicy::None,
                    "container" | "auto" => out.fallback = FallbackPolicy::Container,
                    _ => {}
                }
            }
            _ => {}
        }
    }

    out
}

fn parse_os(raw: &str) -> Option<OsKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "linux" => Some(OsKind::Linux),
        "macos" | "darwin" | "osx" => Some(OsKind::Macos),
        "windows" | "win" | "win32" | "win64" => Some(OsKind::Windows),
        _ => None,
    }
}

fn parse_arch(raw: &str) -> Option<ArchKind> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "x86_64" | "x86-64" | "amd64" | "x64" => Some(ArchKind::X86_64),
        "aarch64" | "arm64" => Some(ArchKind::Aarch64),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::build::bazel::remote::execution::v2::platform::Property;

    fn prop(name: &str, value: &str) -> Property {
        Property {
            name: name.to_owned(),
            value: value.to_owned(),
        }
    }

    #[test]
    fn maps_reapi_platform_properties_to_route_constraints() {
        let p = Platform {
            properties: vec![
                prop("OSFamily", "darwin"),
                prop("ISA", "arm64"),
                prop("gpu", "true"),
                prop("cloudbuild:require", "ios-signing,xcode"),
                prop("cloudbuild:node", "mac-01"),
                prop("cloudbuild:fallback", "none"),
                prop("cloudbuild:min-ram-mb", "32768"),
            ],
        };
        let c = platform_to_route_constraints(Some(&p), None, &RouteConstraints::default());
        assert_eq!(c.os, Some(OsKind::Macos));
        assert_eq!(c.arch, Some(ArchKind::Aarch64));
        assert!(c.gpu);
        assert_eq!(c.node.as_ref().map(NodeId::as_str), Some("mac-01"));
        assert_eq!(c.fallback, FallbackPolicy::None);
        assert_eq!(c.min_memory_mb, Some(32768));
        assert_eq!(c.require_tags.len(), 2);
    }

    #[test]
    fn action_platform_overrides_command_platform() {
        let cmd_p = Platform {
            properties: vec![prop("OSFamily", "linux")],
        };
        let act_p = Platform {
            properties: vec![prop("OSFamily", "windows"), prop("ISA", "amd64")],
        };
        let c =
            platform_to_route_constraints(Some(&act_p), Some(&cmd_p), &RouteConstraints::default());
        assert_eq!(c.os, Some(OsKind::Windows));
        assert_eq!(c.arch, Some(ArchKind::X86_64));
    }
}
