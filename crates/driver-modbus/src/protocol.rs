//! Pure-Rust async Modbus client supporting:
//! - Standard **Modbus TCP** (MBAP 7-byte header + PDU over `tokio::net::TcpStream`)
//! - **Modbus RTU-over-TCP** (CRC-16 RTU frames over TCP for RS-485 Ethernet gateways)
//! - **Modbus RTU Serial** (pure-Rust POSIX `termios` RS-485/USB serial on Unix, zero `libudev` dep)

use crate::config::{ModbusTcpConfig, ModbusTransportMode};
use bytes::{BufMut, BytesMut};
use std::time::Duration;
use suremimi_driver_sdk::{DriverError, Result};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

/// Compute IEEE/Modbus standard CRC-16 (polynomial `0xA001`, init `0xFFFF`).
/// Transmitted little-endian (`[crc_lo, crc_hi]`) at the end of every Modbus RTU frame.
pub fn crc16_modbus(data: &[u8]) -> u16 {
    let mut crc: u16 = 0xFFFF;
    for &byte in data {
        crc ^= u16::from(byte);
        for _ in 0..8 {
            if (crc & 0x0001) != 0 {
                crc = (crc >> 1) ^ 0xA001;
            } else {
                crc >>= 1;
            }
        }
    }
    crc
}

/// Encode a Modbus RTU ADU frame: `[unit_id][fc][pdu_data...][crc_lo][crc_hi]`.
pub fn encode_rtu_frame(unit_id: u8, fc: u8, pdu_data: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(4 + pdu_data.len());
    frame.push(unit_id);
    frame.push(fc);
    frame.extend_from_slice(pdu_data);
    let crc = crc16_modbus(&frame);
    frame.extend_from_slice(&crc.to_le_bytes());
    frame
}

enum ModbusTransport {
    TcpMbap(TcpStream),
    RtuOverTcp(TcpStream),
    #[cfg(unix)]
    RtuSerial(std::sync::Arc<std::sync::Mutex<std::fs::File>>),
}

/// Standard Modbus function codes supported by [`ModbusTcpClient`].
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

/// Async Modbus transport client (Modbus TCP, RTU-over-TCP, or Unix RTU Serial).
pub struct ModbusTcpClient {
    transport: ModbusTransport,
    next_tx_id: u16,
    io_timeout: Duration,
}

impl ModbusTcpClient {
    /// Open a standard Modbus TCP connection to a slave/gateway.
    pub async fn connect(
        addr: &str,
        connect_timeout: Duration,
        io_timeout: Duration,
    ) -> Result<Self> {
        let stream = connect_tcp_socket(addr, connect_timeout).await?;
        Ok(Self {
            transport: ModbusTransport::TcpMbap(stream),
            next_tx_id: 1,
            io_timeout,
        })
    }

    /// Open a Modbus connection according to a validated [`ModbusTcpConfig`] (TCP, RTU-over-TCP, or RTU Serial).
    pub async fn connect_config(cfg: &ModbusTcpConfig) -> Result<Self> {
        let connect_timeout = Duration::from_millis(cfg.connect_timeout_ms);
        let io_timeout = Duration::from_millis(cfg.io_timeout_ms);
        match &cfg.transport {
            ModbusTransportMode::Tcp => {
                let addr = cfg.socket_addr();
                Self::connect(&addr, connect_timeout, io_timeout).await
            }
            ModbusTransportMode::RtuOverTcp => {
                let addr = cfg.socket_addr();
                let stream = connect_tcp_socket(&addr, connect_timeout).await?;
                Ok(Self {
                    transport: ModbusTransport::RtuOverTcp(stream),
                    next_tx_id: 1,
                    io_timeout,
                })
            }
            ModbusTransportMode::RtuSerial {
                device_path,
                baud_rate,
                parity,
                stop_bits,
            } => {
                #[cfg(unix)]
                {
                    let path = device_path.clone();
                    let baud = *baud_rate;
                    let par = *parity;
                    let sb = *stop_bits;
                    let file = tokio::task::spawn_blocking(move || {
                        open_unix_serial(&path, baud, par, sb)
                    })
                    .await
                    .map_err(|e| DriverError::ConnectionFailed {
                        endpoint: device_path.clone(),
                        reason: format!("serial open task join error: {e}"),
                    })??;
                    Ok(Self {
                        transport: ModbusTransport::RtuSerial(std::sync::Arc::new(
                            std::sync::Mutex::new(file),
                        )),
                        next_tx_id: 1,
                        io_timeout,
                    })
                }
                #[cfg(not(unix))]
                {
                    let _ = (baud_rate, parity, stop_bits);
                    Err(DriverError::InvalidConfig(format!(
                        "direct serial RTU `{device_path}` is only supported on Unix; use `modbus+rtu-tcp://` serial gateway on this OS"
                    )))
                }
            }
        }
    }

    fn alloc_tx_id(&mut self) -> u16 {
        let id = self.next_tx_id;
        self.next_tx_id = self.next_tx_id.wrapping_add(1);
        if self.next_tx_id == 0 {
            self.next_tx_id = 1;
        }
        id
    }

    /// Execute one Modbus request/response round-trip over the configured transport.
    async fn transact(&mut self, unit_id: u8, fc: u8, pdu_data: &[u8]) -> Result<Vec<u8>> {
        let tx_id = self.alloc_tx_id();
        let io_timeout = self.io_timeout;

        match &mut self.transport {
            ModbusTransport::TcpMbap(stream) => {
                let mbap_len = (1 + 1 + pdu_data.len()) as u16;
                let mut frame = BytesMut::with_capacity(7 + 1 + pdu_data.len());
                frame.put_u16(tx_id);
                frame.put_u16(0); // Protocol ID = 0 for Modbus
                frame.put_u16(mbap_len);
                frame.put_u8(unit_id);
                frame.put_u8(fc);
                frame.put_slice(pdu_data);

                let fut = async {
                    stream
                        .write_all(&frame)
                        .await
                        .map_err(|e| DriverError::Protocol(format!("Modbus TCP write failed: {e}")))?;

                    let mut hdr = [0u8; 7];
                    stream.read_exact(&mut hdr).await.map_err(|e| {
                        DriverError::Protocol(format!("Modbus TCP header read failed: {e}"))
                    })?;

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

                    let pdu_len = resp_len - 1;
                    let mut pdu = vec![0u8; pdu_len];
                    stream.read_exact(&mut pdu).await.map_err(|e| {
                        DriverError::Protocol(format!("Modbus TCP PDU read failed: {e}"))
                    })?;

                    validate_pdu_fc(fc, &pdu)
                };

                timeout(io_timeout, fut).await.map_err(|_| DriverError::Timeout {
                    operation: format!("Modbus FC 0x{fc:02X}"),
                    timeout_ms: io_timeout.as_millis() as u64,
                })?
            }
            ModbusTransport::RtuOverTcp(stream) => {
                let frame = encode_rtu_frame(unit_id, fc, pdu_data);
                let fut = async {
                    stream.write_all(&frame).await.map_err(|e| {
                        DriverError::Protocol(format!("Modbus RTU-over-TCP write failed: {e}"))
                    })?;
                    read_rtu_response_async(stream, unit_id, fc).await
                };
                timeout(io_timeout, fut).await.map_err(|_| DriverError::Timeout {
                    operation: format!("Modbus RTU FC 0x{fc:02X}"),
                    timeout_ms: io_timeout.as_millis() as u64,
                })?
            }
            #[cfg(unix)]
            ModbusTransport::RtuSerial(file_arc) => {
                let frame = encode_rtu_frame(unit_id, fc, pdu_data);
                let file_cloned = std::sync::Arc::clone(file_arc);
                let fut = tokio::task::spawn_blocking(move || {
                    transact_rtu_serial_blocking(&file_cloned, unit_id, fc, &frame, io_timeout)
                });
                timeout(io_timeout + Duration::from_millis(200), fut)
                    .await
                    .map_err(|_| DriverError::Timeout {
                        operation: format!("Modbus RTU Serial FC 0x{fc:02X}"),
                        timeout_ms: io_timeout.as_millis() as u64,
                    })?
                    .map_err(|e| DriverError::Protocol(format!("serial task error: {e}")))?
            }
        }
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

async fn connect_tcp_socket(addr: &str, connect_timeout: Duration) -> Result<TcpStream> {
    let stream = timeout(connect_timeout, TcpStream::connect(addr))
        .await
        .map_err(|_| DriverError::Timeout {
            operation: format!("Modbus connect to {addr}"),
            timeout_ms: connect_timeout.as_millis() as u64,
        })?
        .map_err(|e| DriverError::ConnectionFailed {
            endpoint: addr.to_string(),
            reason: e.to_string(),
        })?;
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

fn validate_pdu_fc(fc: u8, pdu: &[u8]) -> Result<Vec<u8>> {
    let resp_fc = *pdu.first().ok_or_else(|| {
        DriverError::Protocol("empty Modbus PDU response".to_string())
    })?;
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
}

fn verify_rtu_crc(adu_without_crc: &[u8], crc_bytes: [u8; 2]) -> Result<()> {
    let expected = crc16_modbus(adu_without_crc);
    let actual = u16::from_le_bytes(crc_bytes);
    if expected != actual {
        return Err(DriverError::Protocol(format!(
            "Modbus RTU CRC mismatch: expected 0x{expected:04X}, got 0x{actual:04X}"
        )));
    }
    Ok(())
}

async fn read_rtu_response_async(stream: &mut TcpStream, unit_id: u8, fc: u8) -> Result<Vec<u8>> {
    let mut head = [0u8; 2];
    stream
        .read_exact(&mut head)
        .await
        .map_err(|e| DriverError::Protocol(format!("Modbus RTU header read failed: {e}")))?;

    let resp_unit = head[0];
    let resp_fc = head[1];
    if resp_unit != unit_id {
        return Err(DriverError::Protocol(format!(
            "Modbus RTU unit id mismatch: expected {unit_id}, got {resp_unit}"
        )));
    }

    if resp_fc == (fc | 0x80) {
        let mut tail = [0u8; 3];
        stream
            .read_exact(&mut tail)
            .await
            .map_err(|e| DriverError::Protocol(format!("Modbus RTU exception read failed: {e}")))?;
        let adu = [resp_unit, resp_fc, tail[0]];
        verify_rtu_crc(&adu, [tail[1], tail[2]])?;
        return Err(DriverError::Protocol(format!(
            "Modbus exception 0x{:02X} ({}) for FC 0x{fc:02X}",
            tail[0],
            exception_name(tail[0])
        )));
    }

    if resp_fc != fc {
        return Err(DriverError::Protocol(format!(
            "Modbus RTU function code mismatch: expected 0x{fc:02X}, got 0x{resp_fc:02X}"
        )));
    }

    let mut adu = vec![resp_unit, resp_fc];
    let data = match fc {
        0x01 | 0x02 | 0x03 | 0x04 => {
            let mut bc = [0u8; 1];
            stream.read_exact(&mut bc).await.map_err(|e| {
                DriverError::Protocol(format!("Modbus RTU byte_count read failed: {e}"))
            })?;
            let count = bc[0] as usize;
            let mut body_and_crc = vec![0u8; count + 2];
            stream.read_exact(&mut body_and_crc).await.map_err(|e| {
                DriverError::Protocol(format!("Modbus RTU payload read failed: {e}"))
            })?;
            adu.push(bc[0]);
            adu.extend_from_slice(&body_and_crc[..count]);
            verify_rtu_crc(&adu, [body_and_crc[count], body_and_crc[count + 1]])?;
            let mut out = Vec::with_capacity(1 + count);
            out.push(bc[0]);
            out.extend_from_slice(&body_and_crc[..count]);
            out
        }
        0x05 | 0x06 | 0x0F | 0x10 => {
            let mut echo_and_crc = [0u8; 6];
            stream.read_exact(&mut echo_and_crc).await.map_err(|e| {
                DriverError::Protocol(format!("Modbus RTU write-echo read failed: {e}"))
            })?;
            adu.extend_from_slice(&echo_and_crc[..4]);
            verify_rtu_crc(&adu, [echo_and_crc[4], echo_and_crc[5]])?;
            echo_and_crc[..4].to_vec()
        }
        other => {
            return Err(DriverError::Protocol(format!(
                "unsupported Modbus RTU function code 0x{other:02X}"
            )));
        }
    };

    Ok(data)
}

#[cfg(unix)]
fn open_unix_serial(
    device_path: &str,
    baud_rate: u32,
    parity: char,
    stop_bits: u8,
) -> Result<std::fs::File> {
    use std::os::unix::io::AsRawFd;

    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(device_path)
        .map_err(|e| DriverError::ConnectionFailed {
            endpoint: device_path.to_string(),
            reason: format!("failed to open serial device: {e}"),
        })?;

    let fd = file.as_raw_fd();
    unsafe {
        let mut tio: libc::termios = std::mem::zeroed();
        if libc::tcgetattr(fd, &mut tio) != 0 {
            return Err(DriverError::ConnectionFailed {
                endpoint: device_path.to_string(),
                reason: format!("tcgetattr failed: {}", std::io::Error::last_os_error()),
            });
        }
        libc::cfmakeraw(&mut tio);
        let speed = match baud_rate {
            1200 => libc::B1200,
            2400 => libc::B2400,
            4800 => libc::B4800,
            9600 => libc::B9600,
            19200 => libc::B19200,
            38400 => libc::B38400,
            57600 => libc::B57600,
            115200 => libc::B115200,
            other => {
                return Err(DriverError::InvalidConfig(format!(
                    "unsupported POSIX serial baud rate `{other}`"
                )));
            }
        };
        libc::cfsetispeed(&mut tio, speed);
        libc::cfsetospeed(&mut tio, speed);

        tio.c_cflag &= !(libc::PARENB | libc::PARODD | libc::CSTOPB | libc::CSIZE);
        tio.c_cflag |= libc::CS8 | libc::CREAD | libc::CLOCAL;
        match parity {
            'E' => tio.c_cflag |= libc::PARENB,
            'O' => tio.c_cflag |= libc::PARENB | libc::PARODD,
            _ => {}
        }
        if stop_bits == 2 {
            tio.c_cflag |= libc::CSTOPB;
        }
        tio.c_cc[libc::VMIN] = 0;
        tio.c_cc[libc::VTIME] = 2;

        if libc::tcsetattr(fd, libc::TCSANOW, &tio) != 0 {
            return Err(DriverError::ConnectionFailed {
                endpoint: device_path.to_string(),
                reason: format!("tcsetattr failed: {}", std::io::Error::last_os_error()),
            });
        }
        libc::tcflush(fd, libc::TCIOFLUSH);
    }

    Ok(file)
}

#[cfg(unix)]
fn read_exact_with_deadline(
    file: &mut std::fs::File,
    buf: &mut [u8],
    deadline: std::time::Instant,
) -> Result<()> {
    use std::io::Read;
    let mut filled = 0usize;
    while filled < buf.len() {
        if std::time::Instant::now() >= deadline {
            return Err(DriverError::Timeout {
                operation: "Modbus RTU serial read".to_string(),
                timeout_ms: 0,
            });
        }
        match file.read(&mut buf[filled..]) {
            Ok(0) => continue,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => {
                return Err(DriverError::Protocol(format!(
                    "Modbus RTU serial read failed: {e}"
                )));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn transact_rtu_serial_blocking(
    file_arc: &std::sync::Arc<std::sync::Mutex<std::fs::File>>,
    unit_id: u8,
    fc: u8,
    frame: &[u8],
    io_timeout: Duration,
) -> Result<Vec<u8>> {
    use std::io::Write;
    let mut file = file_arc
        .lock()
        .map_err(|_| DriverError::Protocol("serial mutex poisoned".to_string()))?;
    let deadline = std::time::Instant::now() + io_timeout;

    file.write_all(frame)
        .map_err(|e| DriverError::Protocol(format!("Modbus RTU serial write failed: {e}")))?;
    file.flush()
        .map_err(|e| DriverError::Protocol(format!("Modbus RTU serial flush failed: {e}")))?;

    let mut head = [0u8; 2];
    read_exact_with_deadline(&mut file, &mut head, deadline)?;
    let (resp_unit, resp_fc) = (head[0], head[1]);
    if resp_unit != unit_id {
        return Err(DriverError::Protocol(format!(
            "Modbus RTU unit id mismatch: expected {unit_id}, got {resp_unit}"
        )));
    }
    if resp_fc == (fc | 0x80) {
        let mut tail = [0u8; 3];
        read_exact_with_deadline(&mut file, &mut tail, deadline)?;
        verify_rtu_crc(&[resp_unit, resp_fc, tail[0]], [tail[1], tail[2]])?;
        return Err(DriverError::Protocol(format!(
            "Modbus exception 0x{:02X} ({}) for FC 0x{fc:02X}",
            tail[0],
            exception_name(tail[0])
        )));
    }
    if resp_fc != fc {
        return Err(DriverError::Protocol(format!(
            "Modbus RTU function code mismatch: expected 0x{fc:02X}, got 0x{resp_fc:02X}"
        )));
    }

    let mut adu = vec![resp_unit, resp_fc];
    match fc {
        0x01 | 0x02 | 0x03 | 0x04 => {
            let mut bc = [0u8; 1];
            read_exact_with_deadline(&mut file, &mut bc, deadline)?;
            let count = bc[0] as usize;
            let mut body_and_crc = vec![0u8; count + 2];
            read_exact_with_deadline(&mut file, &mut body_and_crc, deadline)?;
            adu.push(bc[0]);
            adu.extend_from_slice(&body_and_crc[..count]);
            verify_rtu_crc(&adu, [body_and_crc[count], body_and_crc[count + 1]])?;
            let mut out = Vec::with_capacity(1 + count);
            out.push(bc[0]);
            out.extend_from_slice(&body_and_crc[..count]);
            Ok(out)
        }
        0x05 | 0x06 | 0x0F | 0x10 => {
            let mut echo_and_crc = [0u8; 6];
            read_exact_with_deadline(&mut file, &mut echo_and_crc, deadline)?;
            adu.extend_from_slice(&echo_and_crc[..4]);
            verify_rtu_crc(&adu, [echo_and_crc[4], echo_and_crc[5]])?;
            Ok(echo_and_crc[..4].to_vec())
        }
        other => Err(DriverError::Protocol(format!(
            "unsupported Modbus RTU function code 0x{other:02X}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn crc16_modbus_matches_known_standard_vector() {
        let frame = encode_rtu_frame(0x01, 0x03, &[0x00, 0x00, 0x00, 0x0A]);
        assert_eq!(frame, vec![0x01, 0x03, 0x00, 0x00, 0x00, 0x0A, 0xC5, 0xCD]);
    }

    #[tokio::test]
    async fn modbus_rtu_over_tcp_read_and_write_roundtrip() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut req1 = [0u8; 8];
            sock.read_exact(&mut req1).await.unwrap();
            assert_eq!(req1[0], 1);
            assert_eq!(req1[1], 0x03);
            let resp1 = encode_rtu_frame(1, 0x03, &[4, 0x00, 0x2A, 0x01, 0xF4]);
            sock.write_all(&resp1).await.unwrap();

            let mut req2 = [0u8; 8];
            sock.read_exact(&mut req2).await.unwrap();
            assert_eq!(req2[1], 0x06);
            sock.write_all(&req2).await.unwrap();
        });

        let ep = suremimi_driver_sdk::DriverEndpointConfig::new(
            "mb-rtu-tcp",
            "RTU-over-TCP Test",
            suremimi_driver_sdk::ProtocolKind::ModbusTcp,
            format!("modbus+rtu-tcp://{addr}"),
        );
        let cfg = ModbusTcpConfig::from_endpoint_config(&ep).unwrap();
        assert_eq!(cfg.transport, ModbusTransportMode::RtuOverTcp);

        let mut client = ModbusTcpClient::connect_config(&cfg).await.unwrap();
        let regs = client.read_holding_registers(1, 100, 2).await.unwrap();
        assert_eq!(regs, vec![42, 500]);
        client.write_single_register(1, 100, 777).await.unwrap();

        srv.await.unwrap();
    }
}
