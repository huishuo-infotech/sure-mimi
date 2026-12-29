//! Tag-to-supertable / measurement routing engine for SureMimi Edge Historian.
//!
//! Resolves each archived [`HistoryPoint`] (or compiled [`TagDefinition`]) to a concrete
//! destination table name (TDengine super-table or QuestDB/InfluxDB measurement) plus enriched
//! metadata tags (`workshop`, `device`, `unit`, custom `history_tags`, and UDT `entity_path`/`member_name`)
//! without altering the compact binary Disk WAL format.

use crate::point::HistoryPoint;
use std::collections::{BTreeMap, HashMap};
use suremimi_core_types::{
    DataType, HistoryRouteRule, SuperTableMode, TagDefinition, TagValue, TdengineSuperTableSpec,
    UdtDefinition, WideColumnSpec,
};

/// Static historian routing metadata associated with a compiled tag path.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TagHistoryMeta {
    pub history_target: Option<String>,
    pub entity_path: Option<String>,
    pub member_name: Option<String>,
    pub udt_name: Option<String>,
    pub device: Option<String>,
    pub unit: Option<String>,
    pub tags: BTreeMap<String, String>,
}

/// Resolved destination and enriched metadata for a single historical point.
#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedRoute {
    /// Target TDengine super-table name or QuestDB/InfluxDB measurement name.
    pub target: String,
    /// Originating UDT entity base path (populated for UDT instances; used by wide super-tables).
    pub entity_path: Option<String>,
    /// Originating UDT member name (populated for UDT instances; used by wide super-tables).
    pub member_name: Option<String>,
    /// Combined metadata tags (`default_tags` < `rule.extra_tags` < `tag.tags` + `device`/`unit`).
    pub tags: BTreeMap<String, String>,
}

/// Thread-safe, zero-WAL-overhead routing table shared by [`TdengineSink`](crate::TdengineSink),
/// [`QuestDbSink`](crate::QuestDbSink), and [`InfluxDbSink`](crate::InfluxDbSink).
#[derive(Clone, Debug)]
pub struct HistoryRouter {
    default_target: String,
    rules: Vec<HistoryRouteRule>,
    tag_meta: HashMap<String, TagHistoryMeta>,
    udt_auto_targets: HashMap<String, String>,
    default_tags: BTreeMap<String, String>,
}

impl HistoryRouter {
    /// Construct a minimal router sending all points to `default_target`.
    pub fn single_target(default_target: impl Into<String>) -> Self {
        Self {
            default_target: default_target.into(),
            rules: Vec::new(),
            tag_meta: HashMap::new(),
            udt_auto_targets: HashMap::new(),
            default_tags: BTreeMap::new(),
        }
    }

    /// Construct a full router from expanded [`TagDefinition`]s, routing rules, optional UDT-wide
    /// auto-bindings, and node-level default tags (such as `site` / `workshop`).
    pub fn from_expanded_tags(
        default_target: impl Into<String>,
        rules: Vec<HistoryRouteRule>,
        expanded_tags: &[TagDefinition],
        udt_auto_targets: HashMap<String, String>,
        default_tags: BTreeMap<String, String>,
    ) -> Self {
        let mut tag_meta = HashMap::with_capacity(expanded_tags.len());
        for tag in expanded_tags {
            let mut tags = BTreeMap::new();
            if let Some(dev) = tag.device.as_deref().filter(|s| !s.is_empty()) {
                tags.insert("device".to_string(), dev.to_string());
            }
            if let Some(unit) = tag.unit.as_deref().filter(|s| !s.is_empty()) {
                tags.insert("unit".to_string(), unit.to_string());
            }
            if let Some(udt) = tag.udt_name.as_deref().filter(|s| !s.is_empty()) {
                tags.insert("udt".to_string(), udt.to_string());
            }
            for (k, v) in &tag.history_tags {
                tags.insert(k.clone(), v.clone());
            }
            tag_meta.insert(
                tag.path.clone(),
                TagHistoryMeta {
                    history_target: tag
                        .history_target
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string),
                    entity_path: tag.entity_path.clone(),
                    member_name: tag.member_name.clone(),
                    udt_name: tag.udt_name.clone(),
                    device: tag.device.clone(),
                    unit: tag.unit.clone(),
                    tags,
                },
            );
        }

        Self {
            default_target: default_target.into(),
            rules,
            tag_meta,
            udt_auto_targets,
            default_tags,
        }
    }

    pub fn default_target(&self) -> &str {
        &self.default_target
    }

    /// Resolve routing target and metadata tags for an archived [`HistoryPoint`].
    pub fn resolve_point(&self, pt: &HistoryPoint) -> ResolvedRoute {
        self.resolve(&pt.tag_path, value_data_type(&pt.value))
    }

    /// Resolve routing target and metadata tags for a compiled [`TagDefinition`].
    pub fn resolve_tag_def(&self, tag: &TagDefinition) -> ResolvedRoute {
        self.resolve(&tag.path, tag.data_type)
    }

    /// Resolve destination target & tags by `(tag_path, data_type)`.
    ///
    /// Precedence (most specific to most general):
    /// 1. Explicit `TagDefinition.history_target` (or inherited from UDT member / instance / UDT)
    /// 2. First matching specific rule (with `match_udt` or `match_path`)
    /// 3. Auto-bound wide super-table matching `udt_name` (keeps all members of a UDT together)
    /// 4. First matching generic data-type-only fallback rule (`match_data_type` only)
    /// 5. `default_target`
    pub fn resolve(&self, tag_path: &str, data_type: DataType) -> ResolvedRoute {
        let meta = self.tag_meta.get(tag_path);
        let udt_name = meta.and_then(|m| m.udt_name.as_deref());

        let mut tags = self.default_tags.clone();

        let specific_rule = self
            .rules
            .iter()
            .find(|r| is_specific_rule(r) && rule_matches(r, tag_path, udt_name, data_type));
        let generic_type_rule = self
            .rules
            .iter()
            .find(|r| !is_specific_rule(r) && rule_matches(r, tag_path, udt_name, data_type));

        let (target, active_rule) =
            if let Some(explicit) = meta.and_then(|m| m.history_target.as_deref()) {
                (explicit.to_string(), specific_rule.or(generic_type_rule))
            } else if let Some(rule) = specific_rule {
                (rule.target.clone(), Some(rule))
            } else if let Some(auto_target) = udt_name.and_then(|u| self.udt_auto_targets.get(u)) {
                (auto_target.clone(), None)
            } else if let Some(rule) = generic_type_rule {
                (rule.target.clone(), Some(rule))
            } else {
                (self.default_target.clone(), None)
            };

        if let Some(rule) = active_rule {
            for (k, v) in &rule.extra_tags {
                tags.insert(k.clone(), v.clone());
            }
        }
        if let Some(m) = meta {
            for (k, v) in &m.tags {
                tags.insert(k.clone(), v.clone());
            }
        }

        ResolvedRoute {
            target,
            entity_path: meta.and_then(|m| m.entity_path.clone()),
            member_name: meta.and_then(|m| m.member_name.clone()),
            tags,
        }
    }
}

/// Infer [`WideColumnSpec`]s from matching [`UdtDefinition`]s for any `wide` super-table whose
/// `columns` list was left empty and `udt_name` is set, and return `(resolved_specs, udt_bindings)`.
pub fn resolve_super_table_specs(
    super_tables: &[TdengineSuperTableSpec],
    udts: &[UdtDefinition],
) -> (Vec<TdengineSuperTableSpec>, HashMap<String, String>) {
    let udt_map: HashMap<&str, &UdtDefinition> =
        udts.iter().map(|u| (u.name.as_str(), u)).collect();
    let mut resolved = Vec::with_capacity(super_tables.len());
    let mut udt_auto_targets = HashMap::new();

    for spec in super_tables {
        let mut s = spec.clone();
        if s.mode == SuperTableMode::Wide {
            if let Some(udt_name) = s.udt_name.as_deref() {
                udt_auto_targets.insert(udt_name.to_string(), s.name.clone());
                if s.columns.is_empty() {
                    if let Some(udt) = udt_map.get(udt_name) {
                        let any_hist = udt.members.iter().any(|m| m.history_enabled);
                        for m in &udt.members {
                            if !any_hist || m.history_enabled {
                                s.columns.push(WideColumnSpec {
                                    name: m.name.clone(),
                                    member: Some(m.name.clone()),
                                    data_type: m.data_type,
                                });
                            }
                        }
                    }
                }
            }
        }
        resolved.push(s);
    }

    (resolved, udt_auto_targets)
}

fn value_data_type(v: &TagValue) -> DataType {
    match v {
        TagValue::Null => DataType::Null,
        TagValue::Bool(_) => DataType::Bool,
        TagValue::I32(_) => DataType::I32,
        TagValue::I64(_) => DataType::I64,
        TagValue::F32(_) => DataType::F32,
        TagValue::F64(_) => DataType::F64,
        TagValue::Str(_) => DataType::Str,
    }
}

fn is_specific_rule(rule: &HistoryRouteRule) -> bool {
    rule.match_udt.as_deref().is_some_and(|s| !s.is_empty())
        || rule.match_path.as_deref().is_some_and(|s| !s.is_empty())
}

fn rule_matches(
    rule: &HistoryRouteRule,
    tag_path: &str,
    udt_name: Option<&str>,
    data_type: DataType,
) -> bool {
    if let Some(req_udt) = rule.match_udt.as_deref().filter(|s| !s.is_empty()) {
        if udt_name != Some(req_udt) {
            return false;
        }
    }
    if let Some(pat) = rule.match_path.as_deref().filter(|s| !s.is_empty()) {
        if !glob_matches(pat, tag_path) {
            return false;
        }
    }
    if !rule.match_data_type.is_empty() && !rule.match_data_type.contains(&data_type) {
        return false;
    }
    // Require at least one selector predicate so an empty rule doesn't accidentally swallow everything
    rule.match_udt.as_deref().is_some_and(|s| !s.is_empty())
        || rule.match_path.as_deref().is_some_and(|s| !s.is_empty())
        || !rule.match_data_type.is_empty()
}

/// UNS path glob matcher supporting `*` (within a segment) and `**` (zero or more `/` segments).
pub fn glob_matches(pattern: &str, path: &str) -> bool {
    let p_segs: Vec<&str> = pattern.split('/').collect();
    let s_segs: Vec<&str> = path.split('/').collect();
    match_segments(&p_segs, &s_segs)
}

fn match_segments(pat: &[&str], segs: &[&str]) -> bool {
    if pat.is_empty() {
        return segs.is_empty();
    }
    if pat[0] == "**" {
        // `**` matches 0 segments or 1+ segments
        if match_segments(&pat[1..], segs) {
            return true;
        }
        if !segs.is_empty() && match_segments(pat, &segs[1..]) {
            return true;
        }
        return false;
    }
    if segs.is_empty() {
        return false;
    }
    if segment_wildcard_match(pat[0], segs[0]) {
        match_segments(&pat[1..], &segs[1..])
    } else {
        false
    }
}

fn segment_wildcard_match(pat: &str, text: &str) -> bool {
    if pat == "*" {
        return true;
    }
    let p: Vec<char> = pat.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_idx: Option<usize> = None;
    let mut match_idx = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use suremimi_core_types::DeadbandMode;

    #[test]
    fn glob_matches_single_and_double_wildcards() {
        assert!(glob_matches("Plant/Paint/Oven/**", "Plant/Paint/Oven/Zone1/ActTemp"));
        assert!(glob_matches("Plant/Paint/Oven/**", "Plant/Paint/Oven/MasterRun"));
        assert!(!glob_matches("Plant/Paint/Oven/**", "Plant/Weld/Rob01/Current"));
        assert!(glob_matches("Plant/*/Zone*/Act*", "Plant/Oven/Zone1/ActTemp"));
        assert!(!glob_matches("Plant/*/ActTemp", "Plant/Oven/Zone1/ActTemp"));
        assert!(glob_matches("**/PowerKW", "Plant/Energy/Main/PowerKW"));
        assert!(glob_matches("**/PowerKW", "PowerKW"));
    }

    #[test]
    fn router_honors_explicit_rule_udt_and_default_precedence() {
        let tags = vec![
            TagDefinition {
                path: "Plant/Paint/Oven/Zone1/ActTemp".into(),
                data_type: DataType::F64,
                unit: Some("C".into()),
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "default_1000ms".into(),
                device: Some("PLC_OVEN".into()),
                source_address: None,
                expression: None,
                writable: false,
                history_enabled: true,
                history_target: None,
                history_tags: BTreeMap::from([("zone".into(), "Z1".into())]),
                history_group: None,
                history_policy: None,
                entity_path: Some("Plant/Paint/Oven/Zone1".into()),
                member_name: Some("ActTemp".into()),
                udt_name: Some("OvenZone".into()),
                initial_value: None,
            },
            TagDefinition {
                path: "Plant/Paint/Oven/Zone1/ExplicitOverride".into(),
                data_type: DataType::F64,
                unit: None,
                deadband_mode: DeadbandMode::None,
                deadband_value: 0.0,
                scan_class: "default_1000ms".into(),
                device: Some("PLC_OVEN".into()),
                source_address: None,
                expression: None,
                writable: false,
                history_enabled: true,
                history_target: Some("st_custom_vip".into()),
                history_tags: BTreeMap::new(),
                history_group: None,
                history_policy: None,
                entity_path: Some("Plant/Paint/Oven/Zone1".into()),
                member_name: Some("ExplicitOverride".into()),
                udt_name: Some("OvenZone".into()),
                initial_value: None,
            },
        ];

        let rules = vec![
            HistoryRouteRule {
                match_udt: None,
                match_path: Some("Plant/Energy/**".into()),
                match_data_type: Vec::new(),
                target: "st_energy".into(),
                extra_tags: BTreeMap::from([("domain".into(), "energy".into())]),
            },
            HistoryRouteRule {
                match_udt: None,
                match_path: None,
                match_data_type: vec![DataType::Bool],
                target: "st_discrete".into(),
                extra_tags: BTreeMap::new(),
            },
        ];

        let udt_auto = HashMap::from([("OvenZone".into(), "st_oven_zone".into())]);
        let defaults = BTreeMap::from([("workshop".into(), "PaintShop".into())]);

        let router = HistoryRouter::from_expanded_tags(
            "st_analog",
            rules,
            &tags,
            udt_auto,
            defaults,
        );

        // 1. Explicit tag override beats everything
        let r1 = router.resolve("Plant/Paint/Oven/Zone1/ExplicitOverride", DataType::F64);
        assert_eq!(r1.target, "st_custom_vip");

        // 2. UDT auto-binding catches OvenZone
        let r2 = router.resolve("Plant/Paint/Oven/Zone1/ActTemp", DataType::F64);
        assert_eq!(r2.target, "st_oven_zone");
        assert_eq!(r2.entity_path.as_deref(), Some("Plant/Paint/Oven/Zone1"));
        assert_eq!(r2.member_name.as_deref(), Some("ActTemp"));
        assert_eq!(r2.tags.get("workshop").map(String::as_str), Some("PaintShop"));
        assert_eq!(r2.tags.get("zone").map(String::as_str), Some("Z1"));
        assert_eq!(r2.tags.get("device").map(String::as_str), Some("PLC_OVEN"));

        // 3. Glob path rule catches Energy
        let r3 = router.resolve("Plant/Energy/Line1/PowerKW", DataType::F64);
        assert_eq!(r3.target, "st_energy");
        assert_eq!(r3.tags.get("domain").map(String::as_str), Some("energy"));

        // 4. DataType rule catches Bool
        let r4 = router.resolve("Plant/Conveyor/Running", DataType::Bool);
        assert_eq!(r4.target, "st_discrete");

        // 5. Fallback default
        let r5 = router.resolve("Plant/Misc/Pressure", DataType::F64);
        assert_eq!(r5.target, "st_analog");
    }
}
