//! Generates a realistic multi-workshop automotive plant UNS topology (Stamping / Welding /
//! Painting / Assembly) scaled to any tag count (default 1,000,000 tags).

use std::time::{Duration, Instant};
use suremimi_core_types::{DataType, DeadbandMode};
use suremimi_tag_engine::{TagEngine, TagEngineError, TagRegistration};

const WORKSHOPS: [&str; 4] = ["Stamping", "Welding", "Painting", "Assembly"];

struct SignalSpec {
    name: &'static str,
    data_type: DataType,
    deadband_mode: DeadbandMode,
    deadband_value: f32,
    history: bool,
    scan_class_id: u8,
}

/// 20 realistic industrial signals per equipment unit (robot / press / booth / spindle).
const UNIT_SIGNALS: [SignalSpec; 20] = [
    SignalSpec { name: "Current", data_type: DataType::F64, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.05, history: true, scan_class_id: 0 },
    SignalSpec { name: "Voltage", data_type: DataType::F64, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.05, history: true, scan_class_id: 0 },
    SignalSpec { name: "Torque", data_type: DataType::F64, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.05, history: true, scan_class_id: 0 },
    SignalSpec { name: "Temperature", data_type: DataType::F64, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.1, history: true, scan_class_id: 1 },
    SignalSpec { name: "Pressure", data_type: DataType::F64, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.02, history: true, scan_class_id: 1 },
    SignalSpec { name: "Speed", data_type: DataType::F64, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.1, history: true, scan_class_id: 0 },
    SignalSpec { name: "PowerKW", data_type: DataType::F64, deadband_mode: DeadbandMode::Percent, deadband_value: 0.2, history: true, scan_class_id: 1 },
    SignalSpec { name: "FlowRate", data_type: DataType::F64, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.05, history: true, scan_class_id: 1 },
    SignalSpec { name: "VibrationX", data_type: DataType::F32, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.02, history: true, scan_class_id: 0 },
    SignalSpec { name: "VibrationY", data_type: DataType::F32, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.02, history: true, scan_class_id: 0 },
    SignalSpec { name: "CycleTimeMs", data_type: DataType::F32, deadband_mode: DeadbandMode::Absolute, deadband_value: 1.0, history: true, scan_class_id: 1 },
    SignalSpec { name: "ServoPos", data_type: DataType::F64, deadband_mode: DeadbandMode::Absolute, deadband_value: 0.05, history: false, scan_class_id: 0 },
    SignalSpec { name: "PartCount", data_type: DataType::I32, deadband_mode: DeadbandMode::None, deadband_value: 0.0, history: true, scan_class_id: 1 },
    SignalSpec { name: "GoodCount", data_type: DataType::I32, deadband_mode: DeadbandMode::None, deadband_value: 0.0, history: true, scan_class_id: 1 },
    SignalSpec { name: "FaultCode", data_type: DataType::I32, deadband_mode: DeadbandMode::None, deadband_value: 0.0, history: true, scan_class_id: 0 },
    SignalSpec { name: "RecipeId", data_type: DataType::I32, deadband_mode: DeadbandMode::None, deadband_value: 0.0, history: false, scan_class_id: 2 },
    SignalSpec { name: "Running", data_type: DataType::Bool, deadband_mode: DeadbandMode::None, deadband_value: 0.0, history: true, scan_class_id: 0 },
    SignalSpec { name: "CycleDone", data_type: DataType::Bool, deadband_mode: DeadbandMode::None, deadband_value: 0.0, history: true, scan_class_id: 0 },
    SignalSpec { name: "AlarmActive", data_type: DataType::Bool, deadband_mode: DeadbandMode::None, deadband_value: 0.0, history: true, scan_class_id: 0 },
    SignalSpec { name: "EStopOk", data_type: DataType::Bool, deadband_mode: DeadbandMode::None, deadband_value: 0.0, history: true, scan_class_id: 0 },
];

#[derive(Clone, Debug)]
pub struct TopologyStats {
    pub tags_registered: usize,
    pub units_generated: usize,
    pub elapsed: Duration,
}

/// Populate `engine` with `target_tags` realistic automotive-plant-scale UNS paths.
///
/// Path format: `Plant/{Workshop}/L{line:02}/St{station:02}/Eq{eq:02}/{Signal}` (~46 bytes avg).
pub fn populate_automotive_plant(
    engine: &TagEngine,
    target_tags: usize,
) -> Result<TopologyStats, TagEngineError> {
    let start = Instant::now();
    const CHUNK_SIZE: usize = 50_000;
    let mut batch = Vec::with_capacity(CHUNK_SIZE);

    let mut remaining = target_tags;
    let mut unit_seq: usize = 0;

    while remaining > 0 {
        let workshop = WORKSHOPS[unit_seq % WORKSHOPS.len()];
        let unit_in_shop = unit_seq / WORKSHOPS.len();
        let line = (unit_in_shop / 400) + 1;
        let rem_line = unit_in_shop % 400;
        let station = (rem_line / 20) + 1;
        let eq = (rem_line % 20) + 1;

        for sig in &UNIT_SIGNALS {
            if remaining == 0 {
                break;
            }
            let path = format!(
                "Plant/{workshop}/L{line:02}/St{station:02}/Eq{eq:02}/{}",
                sig.name
            );
            batch.push(TagRegistration {
                path,
                data_type: sig.data_type,
                deadband_mode: sig.deadband_mode,
                deadband_value: sig.deadband_value,
                history_enabled: sig.history,
                is_expression: false,
                scan_class_id: sig.scan_class_id,
            });
            remaining -= 1;

            if batch.len() >= CHUNK_SIZE {
                engine.register_batch(&batch)?;
                batch.clear();
            }
        }
        unit_seq += 1;
    }

    if !batch.is_empty() {
        engine.register_batch(&batch)?;
    }

    Ok(TopologyStats {
        tags_registered: engine.tag_count(),
        units_generated: unit_seq,
        elapsed: start.elapsed(),
    })
}

/// Returns the deterministic data type assigned to `tag_id` by `populate_automotive_plant`.
#[inline(always)]
pub const fn signal_data_type_for_id(raw_id: u32) -> DataType {
    UNIT_SIGNALS[(raw_id as usize) % UNIT_SIGNALS.len()].data_type
}
