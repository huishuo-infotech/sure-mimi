//! Pure-Rust async Modbus TCP client using direct MBAP + PDU framing over `tokio::net::TcpStream`.

use bytes::{BufMut, BytesMut};
use std::time::Duration;
use suremimi_driver_sdk::{DriverError, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

/// Standard Modbus TCP function codes supported by [`ModbusTcpClient`].
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum ModbusFunctionCode {
    ReadCoils = 0x01,
    ReadDiscreteInputs = 0x02,
    ReadHoldingRegisters = 0x03,
    ReadInputRegisters = 0x04,
    WriteSingleCoil = 0x05,
    WriteSingleRegister = 0x06,
    WriteMultipleRegisters = 0x10,
}

/// Async Modbus TCP transport client.
pub struct ModbusTcpClient {
    stream: TcpStream,
    next_tx_id: u16,
    io_timeout: Duration,
}

impl ModbusTcpClient {
    /// Open a TCP connection to a Modbus TCP slave/gateway.
    pub async fn connect(
        addr: &str,
        connect_timeout: Duration,
        io_timeout: Duration,
    ) -> Result<Self> {
        let stream = timeout(connect_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| DriverError::Timeout {
                operation: format!("Modbus TCP connect to {addr}"),
                timeout_ms: connect_timeout.as_millis() as u64,
            })?
            .map_err(|e| DriverError::ConnectionFailed {
                endpoint: addr.to_string(),
                reason: e.to_string(),
            })?;
        let _ = stream.set_nodelay(true);
        Ok(Self {
            stream,
            next_tx_id: 1,
            io_timeout,
        })
    }

    fn alloc_tx_id(&mut self) -> u16 {
        let id = self.next_tx_id;
        self.next_tx_id = self.next_tx_id.wrapping_add(1);
        if self.next_tx_id == 0 {
            self.next_tx_id = 1;
        }
        id
    }

    /// Execute one MBAP + PDU request/response round-trip.
    async fn transact(&mut self, unit_id: u8, fc: u8, pdu_data: &[u8]) -> Result<Vec<u8>> {
        let tx_id = self.alloc_tx_id();
        let mbap_len = (1 + 1 + pdu_data.len()) as u16; // unit_id + fc + pdu_data

        let mut frame = BytesMut::with_capacity(7 + 1 + pdu_data.len());
        frame.put_u16(tx_id);
        frame.put_u16(0); // Protocol ID = 0 for Modbus
        frame.put_u16(mbap_len);
        frame.put_u8(unit_id);
        frame.put_u8(fc);
        frame.put_slice(pdu_data);

        let io_timeout = self.io_timeout;
        let fut = async {
            self.stream
                .write_all(&frame)
                .await
                .map_err(|e| DriverError::Protocol(format!("Modbus TCP write failed: {e}")))?;

            let mut hdr = [0u8; 7];
            self.stream
                .read_exact(&mut hdr)
                .await
                .map_err(|e| DriverError::Protocol(format!("Modbus TCP header read failed: {e}")))?;

            let resp_tx = u16::from_be_bytes([hdr[0], hdr[1]]);
            let proto_id = u16::from_be_bytes([hdr[2], hdr[3]]);
            let resp_len = u16::from_be_bytes([hdr[4], hdr[5]]) as usize;
            let resp_unit = hdr[6];

            if proto_id != 0 {
                return Err(DriverError::Protocol(format!(
                    "unexpected Modbus protocol id {proto_id}"
                )));
            }
            if resp_tx != tx_id {
                return Err(DriverError::Protocol(format!(
                    "Modbus transaction id mismatch: expected {tx_id}, got {resp_tx}"
                )));
            }
            if resp_unit != unit_id {
                return Err(DriverError::Protocol(format!(
                    "Modbus unit id mismatch: expected {unit_id}, got {resp_unit}"
                )));
            }
            if resp_len < 2 {
                return Err(DriverError::Protocol(format!(
                    "invalid Modbus MBAP length {resp_len}"
                )));
            }

            let pdu_len = resp_len - 1; // exclude unit_id already read in hdr[6]
            let mut pdu = vec![0u8; pdu_len];
            self.stream
                .read_exact(&mut pdu)
                .await
                .map_err(|e| DriverError::Protocol(format!("Modbus TCP PDU read failed: {e}")))?;

            let resp_fc = pdu[0];
            if resp_fc == (fc | 0x80) {
                let exc = pdu.get(1).copied().unwrap_or(0);
                return Err(DriverError::Protocol(format!(
                    "Modbus exception 0x{exc:02X} ({}) for FC 0x{fc:02X}",
                    exception_name(exc)
                )));
            }
            if resp_fc != fc {
                return Err(DriverError::Protocol(format!(
                    "Modbus function code mismatch: expected 0x{fc:02X}, got 0x{resp_fc:02X}"
                )));
            }

            Ok(pdu[1..].to_vec())
        };

        timeout(io_timeout, fut).await.map_err(|_| DriverError::Timeout {
            operation: format!("Modbus FC 0x{fc:02X}"),
            timeout_ms: io_timeout.as_millis() as u64,
        })?
    }

    /// FC01: Read Coils.
    pub async fn read_coils(
        &mut self,
        unit_id: u8,
        start_addr: u16,
        quantity: u16,
    ) -> Result<Vec<bool>> {
        self.read_bits(
            unit_id,
            ModbusFunctionCode::ReadCoils as u8,
            start_addr,
            quantity,
        )
        .await
    }

    /// FC02: Read Discrete Inputs.
    pub async fn read_discrete_inputs(
        &mut self,
        unit_id: u8,
        start_addr: u16,
        quantity: u16,
    ) -> Result<Vec<bool>> {
        self.read_bits(
            unit_id,
            ModbusFunctionCode::ReadDiscreteInputs as u8,
            start_addr,
            quantity,
        )
        .await
    }

    async fn read_bits(
        &mut self,
        unit_id: u8,
        fc: u8,
        start_addr: u16,
        quantity: u16,
    ) -> Result<Vec<bool>> {
        let mut req = [0u8; 4];
        req[0..2].copy_from_slice(&start_addr.to_be_bytes());
        req[2..4].copy_from_slice(&quantity.to_be_bytes());

        let data = self.transact(unit_id, fc, &req).await?;
        let byte_count = *data.first().ok_or_else(|| {
            DriverError::Protocol("empty Modbus bit-read response".to_string())
        })? as usize;
        if data.len() < 1 + byte_count {
            return Err(DriverError::Protocol(format!(
                "truncated Modbus bit-read response: expected {} bytes, got {}",
                1 + byte_count,
                data.len()
            )));
        }
        let mut out = Vec::with_capacity(quantity as usize);
        for i in 0..(quantity as usize) {
            let byte = data[1 + (i / 8)];
            out.push(((byte >> (i % 8)) & 1) != 0);
        }
        Ok(out)
    }

    /// FC03: Read Holding Registers.
    pub async fn read_holding_registers(
        &mut self,
        unit_id: u8,
        start_addr: u16,
        quantity: u16,
    ) -> Result<Vec<u16>> {
        self.read_regs(
            unit_id,
            ModbusFunctionCode::ReadHoldingRegisters as u8,
            start_addr,
            quantity,
        )
        .await
    }

    /// FC04: Read Input Registers.
    pub async fn read_input_registers(
        &mut self,
        unit_id: u8,
        start_addr: u16,
        quantity: u16,
    ) -> Result<Vec<u16>> {
        self.read_regs(
            unit_id,
            ModbusFunctionCode::ReadInputRegisters as u8,
            start_addr,
            quantity,
        )
        .await
    }

    async fn read_regs(
        &mut self,
        unit_id: u8,
        fc: u8,
        start_addr: u16,
        quantity: u16,
    ) -> Result<Vec<u16>> {
        let mut req = [0u8; 4];
        req[0..2].copy_from_slice(&start_addr.to_be_bytes());
        req[2..4].copy_from_slice(&quantity.to_be_bytes());

        let data = self.transact(unit_id, fc, &req).await?;
        let byte_count = *data.first().ok_or_else(|| {
            DriverError::Protocol("empty Modbus register-read response".to_string())
        })? as usize;
        let expected = (quantity as usize) * 2;
        if byte_count != expected || data.len() < 1 + expected {
            return Err(DriverError::Protocol(format!(
                "invalid Modbus register-read byte count: expected {expected}, got {byte_count}"
            )));
        }
        let mut out = Vec::with_capacity(quantity as usize);
        for chunk in data[1..(1 + expected)].chunks_exact(2) {
            out.push(u16::from_be_bytes([chunk[0], chunk[1]]));
        }
        Ok(out)
    }

    /// FC05: Write Single Coil.
    pub async fn write_single_coil(
        &mut self,
        unit_id: u8,
        addr: u16,
        value: bool,
    ) -> Result<()> {
        let mut req = [0u8; 4];
        req[0..2].copy_from_slice(&addr.to_be_bytes());
        req[2..4].copy_from_slice(&(if value { 0xFF00u16 } else { 0x0000u16 }).to_be_bytes());
        let _ = self
            .transact(unit_id, ModbusFunctionCode::WriteSingleCoil as u8, &req)
            .await?;
        Ok(())
    }

    /// FC06: Write Single Holding Register.
    pub async fn write_single_register(
        &mut self,
        unit_id: u8,
        addr: u16,
        value: u16,
    ) -> Result<()> {
        let mut req = [0u8; 4];
        req[0..2].copy_from_slice(&addr.to_be_bytes());
        req[2..4].copy_from_slice(&value.to_be_bytes());
        let _ = self
            .transact(
                unit_id,
                ModbusFunctionCode::WriteSingleRegister as u8,
                &req,
            )
            .await?;
        Ok(())
    }

    /// FC16 (0x10): Write Multiple Holding Registers.
    pub async fn write_multiple_registers(
        &mut self,
        unit_id: u8,
        start_addr: u16,
        values: &[u16],
    ) -> Result<()> {
        if values.is_empty() || values.len() > 123 {
            return Err(DriverError::Protocol(format!(
                "FC16 register count {} out of range 1..=123",
                values.len()
            )));
        }
        let byte_count = (values.len() * 2) as u8;
        let mut req = BytesMut::with_capacity(5 + values.len() * 2);
        req.put_u16(start_addr);
        req.put_u16(values.len() as u16);
        req.put_u8(byte_count);
        for &v in values {
            req.put_u16(v);
        }
        let _ = self
            .transact(
                unit_id,
                ModbusFunctionCode::WriteMultipleRegisters as u8,
                &req,
            )
            .await?;
        Ok(())
    }
}

fn exception_name(code: u8) -> &'static str {
    match code {
        0x01 => "Illegal Function",
        0x02 => "Illegal Data Address",
        0x03 => "Illegal Data Value",
        0x04 => "Server Device Failure",
        0x05 => "Acknowledge",
        0x06 => "Server Device Busy",
        0x0A => "Gateway Path Unavailable",
        0x0B => "Gateway Target Device Failed To Respond",
        _ => "Unknown Exception",
    }
}
