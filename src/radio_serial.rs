//! 音频模块的串口线程。
//!
//! `serialport` 在 Windows 上是阻塞式 API，所以单独开一条 OS 线程拥有端口：
//! 每次 `read` 最多阻塞 [`READ_TIMEOUT`]，醒来后先把待发指令写干净，再解析收到的字节。
//! 端口掉线（拔线、被别的程序占用）会自动按 [`RECONNECT_DELAY`] 重试，
//! 重开时会丢弃积压的旧指令 —— 一条过期调谐指令在重连后突然执行，比丢掉更危险。

use std::io::{ErrorKind, Read, Write};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use serialport::SerialPort;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;

use crate::radio_link::{self, FrameReader, UpMsg};

/// 单次读阻塞上限，也是待发指令的轮询周期。
const READ_TIMEOUT: Duration = Duration::from_millis(200);
/// 端口异常后的重试间隔。
const RECONNECT_DELAY: Duration = Duration::from_secs(3);
/// 一次最多吞掉的字节数。
const READ_CHUNK: usize = 512;
/// 待下发指令队列深度。921600 下队列很少堆积，但重连 3 秒窗口仍可能积压，
/// 256 足以容纳切源 + 连点调音量而不至于把控制命令挤掉。
const CMD_QUEUE: usize = 256;

/// 串口线程报给应用层的事件。
#[derive(Debug)]
pub enum LinkEvent {
    /// 解出一条上行消息
    Up(UpMsg),
    /// 端口已打开（首次或重连）
    Online { port: String, baud: u32 },
    /// 端口不可用，附带原因
    Offline { reason: String },
    /// 帧级错误：校验不过、消息号不认识等
    Fault(String),
}

/// 已打开的端口 + 发送队列的句柄。
pub struct Handle {
    /// 待写入的完整帧（[`radio_link::encode`] 的产物）
    pub tx: mpsc::Sender<Vec<u8>>,
    pub port: String,
    pub baud: u32,
}

/// 打开端口。`port` 在 Windows 写 `COM5` 这种形式即可，Linux 写 `/dev/ttyUSB0`。
pub fn open(port: &str, baud: u32) -> Result<Box<dyn SerialPort>, String> {
    serialport::new(port, baud)
        .timeout(READ_TIMEOUT)
        .open()
        .map_err(|e| format!("{port}: {e}"))
}

/// 在已打开的端口上启动收发线程。
///
/// 命令队列**有界**（[`CMD_QUEUE`]）：串口线程重连 sleep 期间若无界积压会一直涨内存，
/// 而调谐、音量这类指令都是"最后态"语义，丢掉旧值无害，填满时由调用方丢弃并记 log。
///
/// 事件接收端必须由这里交出去 —— 早先版本在 `worker` 内部建通道、接收端当场被 drop，
/// 结果所有上报事件静默消失，整条链路失效却一个编译错误都不报。
pub fn spawn(
    port: Box<dyn SerialPort>,
    name: String,
    baud: u32,
) -> (Handle, mpsc::UnboundedReceiver<LinkEvent>, JoinHandle<()>) {
    let (tx_cmd, rx_cmd) = mpsc::channel::<Vec<u8>>(CMD_QUEUE);
    let (tx_event, rx_event) = mpsc::unbounded_channel::<LinkEvent>();
    // 端口名要同时给线程（重连时按它重开）和 Handle（给 UI 显示），先拷一份再进闭包，
    // 否则 `move` 闭包会把 name 整个吞掉，后面构造 Handle 时就没得用了。
    let worker_name = name.clone();
    let thread = thread::Builder::new()
        .name("radio-serial".to_string())
        .spawn(move || worker(port, worker_name, baud, rx_cmd, tx_event))
        .expect("串口线程启动失败");
    (
        Handle {
            tx: tx_cmd,
            port: name,
            baud,
        },
        rx_event,
        thread,
    )
}

/// 串口线程主循环。
///
/// 上报事件走通道交给 ticker，而不是线程直接抢状态锁：这样"应用上报 + 推进播放 + 广播"
/// 合并在同一次持锁里完成，全局只剩 ticker 与 on_command 两处碰同一把 `Mutex`，
/// 推送频率也严格锁在 4Hz。
fn worker(
    mut port: Box<dyn SerialPort>,
    name: String,
    baud: u32,
    mut rx: mpsc::Receiver<Vec<u8>>,
    tx_event: mpsc::UnboundedSender<LinkEvent>,
) {
    let mut reader = FrameReader::new();
    let mut buf = [0u8; READ_CHUNK];
    // 上一次对外报出的失败原因。重连每 3 秒试一次，同一个错误刷屏没有意义。
    let mut last_error = String::new();

    // `spawn()` 交进来的端口是已经打开好的，所以 Online 在这里发一次。
    // 之后只有"重开成功"才再发 —— 重开失败绝不能发：早先版本把 Online 放在最外层
    // 循环的开头，端口打不开时 UI 会每 3 秒在"在线/离线"之间抖一次，
    // 还会连带触发一次无意义的 QUERY 拉取。
    emit(
        &tx_event,
        LinkEvent::Online {
            port: name.clone(),
            baud,
        },
    );

    loop {
        // 本轮连接的读写循环，退出即代表端口失效
        loop {
            // 1. 先把积压的控制帧写出去
            let mut broken: Option<String> = None;
            loop {
                match rx.try_recv() {
                    Ok(frame) => {
                        // 写与刷新拆成两步：借用不重叠，失败原因也能分开定位
                        if let Err(e) = port.write_all(&frame) {
                            broken = Some(format!("写入失败：{e}"));
                            break;
                        }
                        if let Err(e) = port.flush() {
                            broken = Some(format!("刷新失败：{e}"));
                            break;
                        }
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return,
                }
            }
            if let Some(reason) = broken {
                emit(&tx_event, LinkEvent::Offline { reason });
                break;
            }

            // 2. 再读一段字节
            let before = reader.checksum_errors;
            match port.read(&mut buf) {
                Ok(0) => {}
                Ok(n) => {
                    for payload in reader.push(&buf[..n]) {
                        match radio_link::decode(&payload) {
                            Ok(msg) => emit(&tx_event, LinkEvent::Up(msg)),
                            Err(e) => emit(&tx_event, LinkEvent::Fault(e.to_string())),
                        }
                    }
                }
                // Windows 超时是 TimedOut，POSIX 是 WouldBlock，都表示"这段时间没数据"
                Err(e) if matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock) => {}
                Err(e) => {
                    emit(&tx_event, LinkEvent::Offline {
                        reason: format!("读取失败：{e}"),
                    });
                    break;
                }
            }
            if reader.checksum_errors > before {
                emit(
                    &tx_event,
                    LinkEvent::Fault(format!(
                        "校验和不匹配（累计 {} 帧）",
                        reader.checksum_errors
                    )),
                );
            }
        }

        // 3. 端口失效：等一会儿再重开，重开时丢掉积压的过期指令
        thread::sleep(RECONNECT_DELAY);
        match open(&name, baud) {
            Ok(fresh) => {
                port = fresh;
                reader = FrameReader::new();
                last_error.clear();
                let mut stale = 0usize;
                while rx.try_recv().is_ok() {
                    stale += 1;
                }
                if stale > 0 {
                    emit(&tx_event, LinkEvent::Fault(format!("重连时丢弃 {stale} 条过期指令")));
                }
                emit(
                    &tx_event,
                    LinkEvent::Online {
                        port: name.clone(),
                        baud,
                    },
                );
            }
            Err(reason) => {
                // 原因没变就不再重复报离线：内层循环退出时已经报过一次了。
                if reason != last_error {
                    last_error = reason.clone();
                    emit(&tx_event, LinkEvent::Offline { reason });
                }
            }
        }
    }
}

fn emit(tx: &mpsc::UnboundedSender<LinkEvent>, event: LinkEvent) {
    // 接收端还在就投递；已经关掉说明应用退出，线程下一轮自然结束
    let _ = tx.send(event);
}
