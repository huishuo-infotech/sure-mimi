//! Contiguous register coalescing planner for minimizing Modbus TCP PDU round-trips.

use crate::address::{ModbusAddress, RegisterArea};
use std::collections::BTreeMap;

/// Tuning parameters for Modbus read coalescing.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct CoalesceOptions {
    /// Maximum unused register/coil gap bridged when merging adjacent reads.
    pub max_gap: u16,
    /// Maximum 16-bit registers requested in a single FC03 / FC04 PDU (Modbus spec <= 125).
    pub max_registers_per_pdu: u16,
    /// Maximum coils / discrete inputs requested in a single FC01 / FC02 PDU (Modbus spec <= 2000).
    pub max_coils_per_pdu: u16,
}

impl Default for CoalesceOptions {
    fn default() -> Self {
        Self {
            max_gap: 8,
            max_registers_per_pdu: 120,
            max_coils_per_pdu: 1900,
        }
    }
}

/// One caller-requested item mapped inside a [`CoalescedReadPlan`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PlannedItem {
    /// Original index in the caller's `node_ids` slice.
    pub request_index: usize,
    pub address: ModbusAddress,
    /// Offset from [`CoalescedReadPlan::start_address`].
    pub offset: u16,
    /// Number of registers (or bits) belonging to this item.
    pub count: u16,
}

/// A single coalesced Modbus TCP read transaction covering one or more requested items.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CoalescedReadPlan {
    pub unit_id: u8,
    pub area: RegisterArea,
    pub start_address: u16,
    pub quantity: u16,
    pub items: Vec<PlannedItem>,
}

/// Group, sort, and coalesce Modbus read requests into minimal PDU batches.
///
/// Groups by `(unit_id, area)`, sorts by starting register address, and merges consecutive
/// items whenever the gap between them is `<= opts.max_gap` and the combined span fits
/// within `max_registers_per_pdu` (or `max_coils_per_pdu` for bit areas).
pub fn coalesce_read_plans(
    requests: &[(usize, ModbusAddress)],
    opts: &CoalesceOptions,
) -> Vec<CoalescedReadPlan> {
    if requests.is_empty() {
        return Vec::new();
    }

    let mut grouped: BTreeMap<(u8, RegisterArea), Vec<(usize, ModbusAddress)>> = BTreeMap::new();
    for &(idx, addr) in requests {
        grouped
            .entry((addr.unit_id, addr.area))
            .or_default()
            .push((idx, addr));
    }

    let mut plans = Vec::new();

    for ((unit_id, area), mut items) in grouped {
        items.sort_by_key(|&(req_idx, addr)| (addr.address, addr.data_type.quantity(), req_idx));

        let max_pdu = if area.is_bit_area() {
            opts.max_coils_per_pdu.clamp(1, 2000)
        } else {
            opts.max_registers_per_pdu.clamp(1, 125)
        };

        let mut current_start: u16 = 0;
        let mut current_end: u32 = 0;
        let mut current_items: Vec<PlannedItem> = Vec::new();

        for (req_idx, addr) in items {
            let item_start = u32::from(addr.address);
            let item_qty = addr.data_type.quantity();
            let item_end = item_start + u32::from(item_qty);

            if current_items.is_empty() {
                current_start = addr.address;
                current_end = item_end;
                current_items.push(PlannedItem {
                    request_index: req_idx,
                    address: addr,
                    offset: 0,
                    count: item_qty,
                });
                continue;
            }

            let gap = item_start.saturating_sub(current_end);
            let merged_end = current_end.max(item_end);
            let merged_span = merged_end - u32::from(current_start);

            if gap <= u32::from(opts.max_gap) && merged_span <= u32::from(max_pdu) {
                current_end = merged_end;
                current_items.push(PlannedItem {
                    request_index: req_idx,
                    address: addr,
                    offset: addr.address - current_start,
                    count: item_qty,
                });
            } else {
                plans.push(CoalescedReadPlan {
                    unit_id,
                    area,
                    start_address: current_start,
                    quantity: (current_end - u32::from(current_start)) as u16,
                    items: std::mem::take(&mut current_items),
                });
                current_start = addr.address;
                current_end = item_end;
                current_items.push(PlannedItem {
                    request_index: req_idx,
                    address: addr,
                    offset: 0,
                    count: item_qty,
                });
            }
        }

        if !current_items.is_empty() {
            plans.push(CoalescedReadPlan {
                unit_id,
                area,
                start_address: current_start,
                quantity: (current_end - u32::from(current_start)) as u16,
                items: current_items,
            });
        }
    }

    plans
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::address::parse_modbus_address;

    #[test]
    fn coalesces_12_scattered_holding_registers_into_2_minimal_fc03_plans() {
        // Cluster 1: registers around 100..=125 (gaps <= 8)
        // Cluster 2: registers around 500..=524 (gap > 8 from cluster 1, internal gaps <= 8)
        let raw_nodes = [
            "hr:510:f32",
            "hr:100:u16",
            "hr:104:i16",
            "hr:500:u16",
            "hr:110:f32",
            "hr:518:u32",
            "hr:116:u16",
            "hr:505:i16",
            "hr:120:f32_cdab",
            "hr:522:f32",
            "hr:124:u16",
            "hr:102:u16",
        ];
        assert_eq!(raw_nodes.len(), 12);

        let parsed: Vec<(usize, ModbusAddress)> = raw_nodes
            .iter()
            .enumerate()
            .map(|(i, s)| (i, parse_modbus_address(s, 1).unwrap()))
            .collect();

        let plans = coalesce_read_plans(&parsed, &CoalesceOptions::default());
        assert_eq!(plans.len(), 2, "expected exactly 2 coalesced FC03 plans");

        // Plan 0: 100..=124 (quantity = 25)
        assert_eq!(plans[0].area, RegisterArea::HoldingRegister);
        assert_eq!(plans[0].start_address, 100);
        assert_eq!(plans[0].quantity, 25);
        assert_eq!(plans[0].items.len(), 7);

        // Plan 1: 500..=523 (522 is f32 => 522..524, quantity = 24)
        assert_eq!(plans[1].area, RegisterArea::HoldingRegister);
        assert_eq!(plans[1].start_address, 500);
        assert_eq!(plans[1].quantity, 24);
        assert_eq!(plans[1].items.len(), 5);

        // Verify offsets match exact relative positions
        for plan in &plans {
            for item in &plan.items {
                assert_eq!(
                    plan.start_address + item.offset,
                    item.address.address
                );
                assert!(item.offset + item.count <= plan.quantity);
            }
        }
    }

    #[test]
    fn splits_plans_when_max_registers_per_pdu_exceeded() {
        let mut reqs = Vec::new();
        for i in 0..10u16 {
            reqs.push((
                i as usize,
                parse_modbus_address(&format!("hr:{}:u16", i * 5), 1).unwrap(),
            ));
        }
        let opts = CoalesceOptions {
            max_gap: 8,
            max_registers_per_pdu: 20,
            max_coils_per_pdu: 1900,
        };
        let plans = coalesce_read_plans(&reqs, &opts);
        assert!(plans.len() >= 3);
        for p in &plans {
            assert!(p.quantity <= 20);
        }
    }
}
