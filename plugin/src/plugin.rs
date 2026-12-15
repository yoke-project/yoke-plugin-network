//! The network Plugin: what the host's network manager knows and does, as questions, commands, streams
//! and occurrences.
//!
//! - **Questions** read: the status, the devices, the access points the manager has seen, the saved
//!   profiles, what this account may do. Each is answered, or failed with a code and a message.
//! - **Commands** act: scan, connect, disconnect, the hotspot, the profiles, an Ethernet address. Each is
//!   acknowledged: `Done`, `Failed` with `<code>: <message>`, or `Accepted` when it is still running after
//!   [`COMMAND_WAIT`], and then `network.job.finished` says how it ended.
//! - **Streams** follow: `network.status` every change of the connection and every step of a connection
//!   being made; `network.devices` the devices, whole, at every change; `network.scan` the access points
//!   in range, and the manager is asked to scan only while it flows.
//! - **The status carries a sequence.** `network.status` is a question and a stream of the same record: a
//!   client that subscribes and then asks holds the present state, and drops what the stream brings at or
//!   below the sequence it was answered with.
//! - **The link keeps a recent history where the application asks for one** (`--history-seconds`): read on
//!   a clock of its own, every `--history-step-ms`, whether or not `network.link` flows, and answered by
//!   `network.history` with the sequence of its last reading. The history is of one device; a change of
//!   device starts it again.
//! - **Every occurrence carries its facts as JSON in its detail**, which is what an interface client
//!   receives; the line is for the log.
//! - **A secret is read and handed on, never written**: no passphrase reaches a log line, an
//!   acknowledgement or a failure's message, and a payload that does not parse is described by where it
//!   fails, not by what it holds.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use yoke_sdk::plugin::{Capability, Command, Declaration, Event, Object, Outcome, Question, Severity, Stream, Unit};

use crate::backend::types as bt;
use crate::history::{History, Refusal, Series};
use crate::backend::{BackendEvent, NetworkBackend, NetworkError};

pub const PLUGIN: &str = "com.yoke.network";
/// The format every answer and every sample states as `schema`.
pub const SCHEMA: u32 = 1;

/// The connection as it stands, with its sequence.
pub const STATUS: &str = "network.status";
/// The devices the manager knows.
pub const DEVICES: &str = "network.devices";
/// The access points the manager has seen.
pub const ACCESS_POINTS: &str = "network.access-points";
/// The saved profiles.
pub const PROFILES: &str = "network.profiles";
/// What this account may do with the manager.
pub const PERMISSIONS: &str = "network.permissions";
/// The link the host is on its network through: its signal, and what it carries, with its sequence.
pub const LINK: &str = "network.link";
/// The radios and the networking as a whole, and what the host reaches.
pub const RADIOS: &str = "network.radios";
/// One profile's settings, whole but for its secrets.
pub const PROFILE: &str = "network.profile";
/// The link's recent history, where the application keeps one.
pub const HISTORY: &str = "network.history";
pub const QUERIES: [&str; 9] = [STATUS, DEVICES, ACCESS_POINTS, PROFILES, PERMISSIONS, LINK, RADIOS, PROFILE, HISTORY];

pub const WIFI_SCAN: &str = "network.wifi.scan";
pub const WIFI_CONNECT: &str = "network.wifi.connect";
pub const WIFI_DISCONNECT: &str = "network.wifi.disconnect";
pub const HOTSPOT_START: &str = "network.wifi.hotspot.start";
pub const HOTSPOT_STOP: &str = "network.wifi.hotspot.stop";
pub const PROFILE_ACTIVATE: &str = "network.profiles.activate";
pub const PROFILE_UPDATE: &str = "network.profiles.update";
pub const PROFILE_FORGET: &str = "network.profiles.forget";
pub const ETHERNET_APPLY: &str = "network.ethernet.apply";
pub const RADIO_SET: &str = "network.radio.set";
pub const DEVICE_CONNECT: &str = "network.device.connect";
pub const DEVICE_DISCONNECT: &str = "network.device.disconnect";
pub const PROFILE_DEACTIVATE: &str = "network.profiles.deactivate";
/// A VPN's file, made a profile.
pub const VPN_IMPORT: &str = "network.vpn.import";
pub const COMMANDS: [&str; 14] = [
    WIFI_SCAN,
    WIFI_CONNECT,
    WIFI_DISCONNECT,
    HOTSPOT_START,
    HOTSPOT_STOP,
    PROFILE_ACTIVATE,
    PROFILE_UPDATE,
    PROFILE_FORGET,
    ETHERNET_APPLY,
    RADIO_SET,
    DEVICE_CONNECT,
    DEVICE_DISCONNECT,
    PROFILE_DEACTIVATE,
    VPN_IMPORT,
];

/// The access points in range, while it flows.
pub const SCAN: &str = "network.scan";
pub const STREAMS: [&str; 4] = [STATUS, DEVICES, SCAN, LINK];

/// The host came onto a network.
pub const CONNECTED: &str = "network.connected";
/// The host is on no network any more.
pub const DISCONNECTED: &str = "network.disconnected";
/// A command acknowledged as still running finished.
pub const JOB_FINISHED: &str = "network.job.finished";
pub const OCCURRENCES: [&str; 3] = [CONNECTED, DISCONNECTED, JOB_FINISHED];

/// How long a command waits for the manager before it is acknowledged as accepted and still running.
pub const COMMAND_WAIT: Duration = Duration::from_secs(25);

/// One capability per question, command, stream and occurrence: an operator may grant reading and
/// withhold acting, and grant a scan without granting a connection.
pub fn declaration() -> Declaration {
    let answer = |q: &&str| Capability { name: format!("query.{q}.answer"), governs: Object::Query(q.to_string()) };
    let accept = |c: &&str| Capability { name: format!("command.{c}.accept"), governs: Object::Command(c.to_string()) };
    let publish = |s: &&str| Capability { name: format!("stream.{s}.publish"), governs: Object::Stream(s.to_string()) };
    let report = |o: &&str| Capability { name: format!("event.{o}.report"), governs: Object::Occurrence(o.to_string()) };
    Declaration {
        id: PLUGIN.into(),
        queries: QUERIES.iter().map(|q| q.to_string()).collect(),
        commands: COMMANDS.iter().map(|c| c.to_string()).collect(),
        streams: vec![
            // A change of the connection is not one a client may miss.
            Stream { id: STATUS.into(), tolerates_loss: false, tolerates_reorder: false, max_frame: 0 },
            // Each of these two is the whole picture again, so a lost one is made good by the next.
            Stream { id: DEVICES.into(), tolerates_loss: true, tolerates_reorder: false, max_frame: 0 },
            Stream { id: SCAN.into(), tolerates_loss: true, tolerates_reorder: false, max_frame: 0 },
            // A reading of the link is whole, and the next one says what a lost one would have.
            Stream { id: LINK.into(), tolerates_loss: true, tolerates_reorder: false, max_frame: 0 },
        ],
        occurrences: OCCURRENCES.iter().map(|o| o.to_string()).collect(),
        capabilities: QUERIES
            .iter()
            .map(answer)
            .chain(COMMANDS.iter().map(accept))
            .chain(STREAMS.iter().map(publish))
            .chain(OCCURRENCES.iter().map(report))
            .collect(),
        ..Default::default()
    }
}

/// What went wrong, in the Plugin's own terms.
#[derive(Debug)]
pub enum Error {
    /// The payload is not what the question or the command takes.
    Invalid(String),
    /// The manager's answer.
    Network(NetworkError),
    /// What was asked for is not kept.
    NotFound(String),
    /// What this deployment will never give, as the application set it up.
    Unsupported(String),
}

impl From<NetworkError> for Error {
    fn from(e: NetworkError) -> Self {
        Error::Network(e)
    }
}

/// The code a failure is reported under.
pub fn code(e: &Error) -> &'static str {
    match e {
        Error::Invalid(_) => "invalid",
        Error::NotFound(_) => "not_found",
        Error::Unsupported(_) => "unsupported",
        Error::Network(e) => match e {
            NetworkError::Unavailable(_) => "unavailable",
            NetworkError::PermissionDenied => "permission_denied",
            NetworkError::Unsupported(_) => "unsupported",
            NetworkError::SsidNotFound => "ssid_not_found",
            NetworkError::AuthFailed => "auth_failed",
            NetworkError::NotFound => "not_found",
            NetworkError::Invalid(_) => "invalid",
            NetworkError::Dbus(_) | NetworkError::Other(_) => "backend",
        },
    }
}

/// The message beside the code. The manager's own words are passed on; none of them is a secret, since
/// the manager is handed secrets and never says them back.
pub fn message(e: &Error) -> String {
    match e {
        Error::Invalid(m) | Error::NotFound(m) | Error::Unsupported(m) => m.clone(),
        Error::Network(e) => e.to_string(),
    }
}

/// Reads a payload, an empty one as `{}`. A payload that does not parse is described by the kind of the
/// fault and where it is, never by the text that failed: the text may be a passphrase.
fn input<T: DeserializeOwned>(what: &str, payload: &[u8]) -> Result<T, Error> {
    let payload = if payload.iter().all(u8::is_ascii_whitespace) { b"{}".as_slice() } else { payload };
    serde_json::from_slice(payload).map_err(|e| {
        let kind = match e.classify() {
            serde_json::error::Category::Data => "a field is missing, unknown or of the wrong type",
            serde_json::error::Category::Syntax | serde_json::error::Category::Eof => "it is not JSON",
            serde_json::error::Category::Io => "it cannot be read",
        };
        Error::Invalid(format!("the payload is not what {what} takes: {kind}, at line {} column {}", e.line(), e.column()))
    })
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct NoInput {}

/// What `network.history` takes.
#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HistoryInput {
    /// `network.link`, the one stream with a history; it is the one when absent.
    pub stream: Option<String>,
    /// The series wanted, by name; all when absent.
    pub series: Option<Vec<String>>,
    /// The span back from now; all that is kept when absent.
    pub seconds: Option<u64>,
    /// At most how many points a series.
    pub points: Option<usize>,
}

/// What the application sets among the unit's arguments.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// How far back the link's history goes; 0, the default, keeps none.
    pub history_seconds: u64,
    /// How often the history reads the link, whether or not `network.link` flows; at least a second.
    pub history_step_ms: u64,
}

impl Default for Config {
    fn default() -> Self {
        Config { history_seconds: 0, history_step_ms: 10_000 }
    }
}

impl Config {
    /// `--history-seconds N` and `--history-step-ms N`; anything else, or a value that does not read,
    /// leaves the default, and a step under a second is a second.
    pub fn from_args(args: impl IntoIterator<Item = String>) -> Self {
        let mut c = Config::default();
        let mut args = args.into_iter();
        while let Some(a) = args.next() {
            let value = args.next();
            let value = value.as_deref();
            match a.as_str() {
                "--history-seconds" => c.history_seconds = value.and_then(|v| v.parse().ok()).unwrap_or(c.history_seconds),
                "--history-step-ms" => c.history_step_ms = value.and_then(|v| v.parse().ok()).unwrap_or(c.history_step_ms),
                _ => {}
            }
        }
        c.history_step_ms = c.history_step_ms.max(1000);
        c
    }
}

/// The series the link's history keeps, in the order a reading gives them.
pub fn link_series() -> Vec<Series> {
    vec![Series::new("rx_bytes_per_s", Some("B/s")), Series::new("tx_bytes_per_s", Some("B/s"))]
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DeviceInput {
    pub device: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EapInput {
    /// `peap`, `ttls` or `tls`.
    pub method: String,
    pub identity: String,
    pub password: Option<String>,
    pub anonymous_identity: Option<String>,
    pub ca_cert_path: Option<String>,
    pub client_cert_path: Option<String>,
    pub private_key_path: Option<String>,
    pub private_key_password: Option<String>,
    /// `mschapv2` or `pap`.
    pub phase2_auth: Option<String>,
}

impl From<EapInput> for bt::EapMaterial {
    fn from(e: EapInput) -> Self {
        bt::EapMaterial {
            method: e.method,
            identity: e.identity,
            password: e.password,
            anonymous_identity: e.anonymous_identity,
            ca_cert_path: e.ca_cert_path,
            client_cert_path: e.client_cert_path,
            private_key_path: e.private_key_path,
            private_key_password: e.private_key_password,
            phase2_auth: e.phase2_auth,
        }
    }
}

fn yes() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectInput {
    pub ssid: String,
    /// The access point's, as `network.access-points` says it — `open`, `wep`, `wpa-psk`, `wpa2-psk`,
    /// `wpa3-psk`, `wpa-eap` — or `psk` for WPA2 and `eap` for 802.1X.
    pub security: String,
    pub password: Option<String>,
    pub eap: Option<EapInput>,
    /// The network does not announce itself.
    #[serde(default)]
    pub hidden: bool,
    #[serde(default = "yes")]
    pub save_profile: bool,
    pub device: Option<String>,
    /// What the steps of this connection carry on `network.status`; the command's identity when absent.
    pub request_id: Option<String>,
}

fn band() -> String {
    "2.4".into()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HotspotInput {
    pub ssid: String,
    pub password: String,
    /// `2.4` or `5`.
    #[serde(default = "band")]
    pub band: String,
    pub channel: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivateInput {
    pub uuid: String,
    pub device: Option<String>,
    pub request_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ipv4Input {
    /// `auto` or `manual`.
    pub method: String,
    pub address: Option<String>,
    pub prefix: Option<u8>,
    pub gateway: Option<String>,
    #[serde(default)]
    pub dns: Vec<String>,
}

impl From<Ipv4Input> for bt::Ipv4Config {
    fn from(p: Ipv4Input) -> Self {
        bt::Ipv4Config { method: p.method, address: p.address, prefix: p.prefix, gateway: p.gateway, dns: p.dns }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateInput {
    pub uuid: String,
    pub autoconnect: Option<bool>,
    pub password: Option<String>,
    pub eap: Option<EapInput>,
    pub ipv4: Option<Ipv4Input>,
    pub ipv6_disabled: Option<bool>,
    /// The profile's name.
    pub name: Option<String>,
    pub autoconnect_priority: Option<i32>,
    /// `yes`, `no` or `unknown`.
    pub metered: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RadioInput {
    /// `wifi`, `wwan` or `networking`.
    pub radio: String,
    pub enabled: bool,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedDeviceInput {
    pub device: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UuidInput {
    pub uuid: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VpnImportInput {
    /// The file, by its absolute path.
    pub path: String,
    /// What it is; where not given, `.conf` is WireGuard's and `.ovpn` OpenVPN's.
    #[serde(default)]
    pub kind: Option<String>,
}

/// The kinds of VPN a file is imported as.
pub const VPN_KINDS: [&str; 7] = ["wireguard", "openvpn", "vpnc", "openconnect", "pptp", "l2tp", "strongswan"];

/// What a VPN's file is, from its kind given or its extension.
pub fn vpn_kind(path: &str, kind: Option<&str>) -> Result<String, Error> {
    if let Some(k) = kind {
        return if VPN_KINDS.contains(&k) {
            Ok(k.to_string())
        } else {
            Err(Error::Invalid(format!("kind is one of {}", VPN_KINDS.join(", "))))
        };
    }
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".conf") {
        Ok("wireguard".into())
    } else if lower.ends_with(".ovpn") {
        Ok("openvpn".into())
    } else {
        Err(Error::Invalid("the kind cannot be told from the file's name: give kind".into()))
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EthernetInput {
    pub device: String,
    pub ipv4: Ipv4Input,
}

fn security(s: &str) -> Result<bt::ApSecurity, Error> {
    match s {
        "open" => Ok(bt::ApSecurity::Open),
        "wep" => Ok(bt::ApSecurity::Wep),
        "wpa-psk" => Ok(bt::ApSecurity::WpaPsk),
        "psk" | "wpa2-psk" => Ok(bt::ApSecurity::Wpa2Psk),
        "wpa3-psk" => Ok(bt::ApSecurity::Wpa3Psk),
        "eap" | "wpa-eap" => Ok(bt::ApSecurity::WpaEap),
        _ => Err(Error::Invalid("security is open, wep, wpa-psk, wpa2-psk, wpa3-psk, wpa-eap, psk or eap".into())),
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

fn device_json(d: &bt::Device) -> Value {
    json!({
        "name": d.name, "mac": d.mac, "kind": d.kind.as_str(), "state": d.state.as_str(), "carrier": d.carrier,
        "ssid": d.ssid, "ip4": d.ip4, "ip6": d.ip6, "gw": d.gw, "dns": d.dns, "speed_mbps": d.speed_mbps,
        "driver": d.driver, "mtu": d.mtu, "connection": d.connection, "connection_uuid": d.connection_uuid,
        "autoconnect": d.autoconnect, "managed": d.managed,
    })
}

fn access_point_json(a: &bt::AccessPoint) -> Value {
    json!({
        "bssid": a.bssid, "ssid": a.ssid, "signal_dbm": a.signal_dbm, "signal_pct": a.signal_pct,
        "frequency_mhz": a.frequency_mhz, "channel": a.channel, "security": a.security.as_str(),
        "in_use": a.in_use, "hidden": a.hidden, "last_seen_ms": a.last_seen_ms,
    })
}

fn profile_json(p: &bt::Profile) -> Value {
    json!({
        "uuid": p.uuid, "id": p.id, "kind": p.kind.as_str(), "ssid": p.ssid,
        "security": p.security.map(|s| s.as_str()), "autoconnect": p.autoconnect, "last_used_unix": p.last_used_unix,
        "active_on": p.active_on,
    })
}

fn connection_json(c: &bt::ConnectionInfo) -> Value {
    json!({ "ssid": c.ssid, "device": c.device, "ip4": c.ip4, "ip6": c.ip6, "gw": c.gw, "dns": c.dns, "signal_dbm": c.signal_dbm })
}

/// The device the host is on a network through: an activated Wi-Fi or Ethernet device, one with a
/// gateway before one without.
fn primary(devices: &[bt::Device]) -> Option<&bt::Device> {
    let on = |d: &&bt::Device| {
        d.state == bt::DeviceState::Activated && matches!(d.kind, bt::DeviceKind::Wifi | bt::DeviceKind::Ethernet)
    };
    devices.iter().filter(on).find(|d| d.gw.is_some()).or_else(|| devices.iter().find(on))
}

/// The connection as it stands, from the devices.
fn standing(devices: &[bt::Device]) -> Value {
    match primary(devices) {
        Some(d) => json!({
            "phase": "connected",
            "connection": { "ssid": d.ssid, "device": d.name, "kind": d.kind.as_str(), "ip4": d.ip4, "ip6": d.ip6, "gw": d.gw, "dns": d.dns },
        }),
        None => json!({ "phase": "disconnected", "connection": null }),
    }
}

/// What the Plugin does on the Session, behind a trait so that a test can stand in for the Core.
pub trait Acts {
    fn answer(&self, q: &Question, payload: Vec<u8>) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
    fn fail(&self, q: &Question, code: &str, message: &str) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
    fn ack(&self, c: &Command, outcome: Outcome, line: &str) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
    /// An occurrence, its facts as JSON in its detail.
    fn report(&self, occurrence: &str, severity: u8, line: &str, detail: Value) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
    fn emit(&self, stream: &str, payload: Vec<u8>) -> impl std::future::Future<Output = Result<(), yoke_sdk::base::Error>>;
}

impl Acts for Unit {
    async fn answer(&self, q: &Question, payload: Vec<u8>) -> Result<(), yoke_sdk::base::Error> {
        Unit::answer(self, q, payload).await
    }
    async fn fail(&self, q: &Question, code: &str, message: &str) -> Result<(), yoke_sdk::base::Error> {
        Unit::fail(self, &q.id, code, message).await
    }
    async fn ack(&self, c: &Command, outcome: Outcome, line: &str) -> Result<(), yoke_sdk::base::Error> {
        Unit::ack(self, c, outcome, line).await
    }
    async fn report(&self, occurrence: &str, severity: u8, line: &str, detail: Value) -> Result<(), yoke_sdk::base::Error> {
        Unit::report(self, occurrence, Some(Severity::of(severity)), line, detail.to_string().into_bytes()).await
    }
    async fn emit(&self, stream: &str, payload: Vec<u8>) -> Result<(), yoke_sdk::base::Error> {
        Unit::emit(self, stream, payload).await
    }
}

/// The connection as last said, and what counts it.
struct Status {
    sequence: u64,
    /// The record without its sequence and its time, so that two of them compare.
    body: Value,
    at: u64,
}

impl Status {
    fn record(&self) -> Value {
        let mut v = json!({ "schema": SCHEMA, "sequence": self.sequence, "at": self.at });
        if let (Some(v), Some(body)) = (v.as_object_mut(), self.body.as_object()) {
            v.extend(body.clone());
        }
        v
    }
}

/// A device's counters as a reading found them, which the next reading's rates are measured from.
type Counted = Option<(String, u64, u64, Instant)>;

/// The link as last read: the reading's count, the record, and the counters each clock read it with —
/// the stream's every 2 s while it flows, the history's every step — so that each rate is the mean over
/// its own clock's interval. Then the history, and the device it is of; and since when the link is up.
struct Link {
    sequence: u64,
    record: Value,
    last: Counted,
    history_last: Counted,
    history: Option<History>,
    history_device: Option<String>,
    up: Option<Up>,
}

/// How long the device the host is on its network through is held without listing the devices again. What
/// the manager says lets it go at once; this is for what it does not say, such as its own end.
const PRIMARY_HELD: Duration = Duration::from_secs(30);

/// The device the host is on its network through, as the devices last listed had it, so that a reading of
/// the link does not list them all. `changes` counts what the manager said: a list begun before a change
/// is not held after it.
#[derive(Default)]
struct Primary {
    changes: u64,
    held: Option<(Instant, Option<(String, bt::DeviceKind)>)>,
}

/// The link up through a device: since when, and the device's counters then, which the bytes of the
/// connection are counted from. Up already at the unit's first reading, it is that reading's time, and the
/// counters are counted from naught: the device's bytes since it came up.
struct Up {
    device: String,
    since_ms: u64,
    rx: u64,
    tx: u64,
}

/// A device's received and sent bytes, as the kernel counts them since it came up.
pub type Counters = Box<dyn Fn(&str) -> Option<(u64, u64)> + Send + Sync>;

/// The kernel's counters of a device, from `/sys/class/net`.
pub fn kernel_counters() -> Counters {
    Box::new(|device: &str| {
        let read = |what: &str| {
            std::fs::read_to_string(format!("/sys/class/net/{device}/statistics/{what}"))
                .ok()?
                .trim()
                .parse::<u64>()
                .ok()
        };
        Some((read("rx_bytes")?, read("tx_bytes")?))
    })
}

pub type Backend = Result<Arc<dyn NetworkBackend>, NetworkError>;

/// The Plugin's state: the manager, the status and its sequence, and which streams flow.
pub struct Net {
    pub backend: Backend,
    status: Mutex<Status>,
    /// The devices as last emitted, so that an unchanged picture is not emitted again.
    devices: Mutex<String>,
    progress: mpsc::Sender<bt::ProgressUpdate>,
    status_flows: AtomicBool,
    devices_flow: AtomicBool,
    scan_flows: AtomicBool,
    link: Mutex<Link>,
    primary: Mutex<Primary>,
    link_flows: AtomicBool,
    counters: Counters,
    config: Config,
}

impl Net {
    /// The second value brings the steps of a connection being made; whoever holds it hands each to
    /// [`Net::on_progress`].
    pub fn new(backend: Backend) -> (Arc<Net>, mpsc::Receiver<bt::ProgressUpdate>) {
        Net::with_counters(backend, kernel_counters())
    }

    /// As [`Net::new`], with the counters a test stands in for the kernel's.
    pub fn with_counters(backend: Backend, counters: Counters) -> (Arc<Net>, mpsc::Receiver<bt::ProgressUpdate>) {
        Net::configured(backend, counters, Config::default())
    }

    /// As [`Net::with_counters`], with what the application set among the unit's arguments.
    pub fn configured(backend: Backend, counters: Counters, config: Config) -> (Arc<Net>, mpsc::Receiver<bt::ProgressUpdate>) {
        let (progress, steps) = mpsc::channel(64);
        let net = Net {
            backend,
            status: Mutex::new(Status { sequence: 0, body: json!({ "phase": "unknown", "connection": null }), at: now_ms() }),
            devices: Mutex::new(String::new()),
            progress,
            status_flows: AtomicBool::new(false),
            devices_flow: AtomicBool::new(false),
            scan_flows: AtomicBool::new(false),
            link: Mutex::new(Link {
                sequence: 0,
                record: Value::Null,
                last: None,
                history_last: None,
                history: None,
                history_device: None,
                up: None,
            }),
            primary: Mutex::new(Primary::default()),
            link_flows: AtomicBool::new(false),
            counters,
            config,
        };
        (Arc::new(net), steps)
    }

    fn manager(&self) -> Result<&dyn NetworkBackend, Error> {
        match &self.backend {
            Ok(b) => Ok(b.as_ref()),
            Err(e) => Err(Error::Network(NetworkError::Unavailable(e.to_string()))),
        }
    }

    pub fn scanning(&self) -> bool {
        self.scan_flows.load(Ordering::Relaxed)
    }

    /// Whether `network.link` flows, which is what the caller reads it on a clock for.
    pub fn linking(&self) -> bool {
        self.link_flows.load(Ordering::Relaxed)
    }

    /// Whether the application keeps a history of the link, which the caller reads it for on a clock of
    /// the history's step.
    pub fn keeps_history(&self) -> bool {
        self.config.history_seconds > 0
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    /// The devices, and the one the host is on its network through held for the readings of the link.
    async fn list_devices(&self, b: &dyn NetworkBackend) -> Result<Vec<bt::Device>, NetworkError> {
        let before = self.primary.lock().unwrap().changes;
        let devices = b.list_devices().await?;
        let mut p = self.primary.lock().unwrap();
        if p.changes == before {
            p.held = Some((Instant::now(), primary(&devices).map(|d| (d.name.clone(), d.kind))));
        }
        Ok(devices)
    }

    /// The device the host is on its network through: the one held, or from the devices listed anew.
    async fn primary_device(&self, b: &dyn NetworkBackend) -> Option<(String, bt::DeviceKind)> {
        if let Some((at, d)) = &self.primary.lock().unwrap().held {
            if at.elapsed() < PRIMARY_HELD {
                return d.clone();
            }
        }
        let devices = self.list_devices(b).await.unwrap_or_default();
        primary(&devices).map(|d| (d.name.clone(), d.kind))
    }

    /// Lets go of the device held: the next reading of the link lists the devices.
    fn forget_primary(&self) {
        let mut p = self.primary.lock().unwrap();
        p.changes += 1;
        p.held = None;
    }

    /// Reads the link once: the device the host is on its network through, the signal of the access
    /// point it is joined to where it is Wi-Fi, and the bytes a second it received and sent since the
    /// last reading of that device on the same clock — none at the first, or after the device changed.
    /// Every reading is counted, whether or not it is emitted; the history's is folded into the history.
    async fn read_link(&self, for_history: bool) -> Value {
        let d = match &self.backend {
            Ok(b) => self.primary_device(b.as_ref()).await,
            Err(_) => None,
        };
        let signal = match (&d, &self.backend) {
            (Some((name, bt::DeviceKind::Wifi)), Ok(b)) => match b.signal_of(name).await {
                Ok(signal) => signal,
                // The device may be gone: the next reading looks again.
                Err(_) => {
                    self.forget_primary();
                    None
                }
            },
            _ => None,
        };
        let now = Instant::now();
        let at = now_ms();
        let counted = d.as_ref().and_then(|(name, _)| (self.counters)(name).map(|(rx, tx)| (name.clone(), rx, tx)));
        let mut guard = self.link.lock().unwrap();
        let link = &mut *guard;
        let base = if for_history { &mut link.history_last } else { &mut link.last };
        let rates = match (&counted, &*base) {
            (Some((name, rx, tx)), Some((was, prx, ptx, then))) if name == was => {
                let seconds = now.duration_since(*then).as_secs_f64();
                if seconds > 0.0 {
                    let rate = |n: u64, p: u64| (n.saturating_sub(p) as f64 / seconds).round() as u64;
                    Some((rate(*rx, *prx), rate(*tx, *ptx)))
                } else {
                    None
                }
            }
            _ => None,
        };
        *base = counted.clone().map(|(name, rx, tx)| (name, rx, tx, now));
        let counts = counted.as_ref().map(|(_, rx, tx)| (*rx, *tx));
        // Up through the same device as before, its counters not gone back: the same connection. Through
        // another, or anew: from now, and its counters now — at the first reading, from naught.
        let first = link.sequence == 0;
        link.up = match (counted, link.up.take()) {
            (Some((name, rx, tx)), Some(up)) if up.device == name && rx >= up.rx && tx >= up.tx => Some(up),
            (Some((name, rx, tx)), _) => Some(Up {
                device: name,
                since_ms: at,
                rx: if first { 0 } else { rx },
                tx: if first { 0 } else { tx },
            }),
            (None, _) => None,
        };
        let totals = match (counts, &link.up) {
            (Some((rx, tx)), Some(up)) => Some((rx - up.rx, tx - up.tx)),
            _ => None,
        };
        link.sequence += 1;
        link.record = json!({
            "schema": SCHEMA,
            "sequence": link.sequence,
            "at": at,
            "device": d.as_ref().map(|(name, _)| name),
            "kind": d.as_ref().map(|(_, kind)| kind.as_str()),
            "signal_pct": signal,
            "rx_bytes_per_s": rates.map(|r| r.0),
            "tx_bytes_per_s": rates.map(|r| r.1),
            "up_since": link.up.as_ref().map(|u| u.since_ms),
            "rx_bytes": totals.map(|t| t.0),
            "tx_bytes": totals.map(|t| t.1),
        });
        if for_history {
            // On no network: no point, and nothing dropped. Through another device: a history anew,
            // starting with this reading.
            if let Some((name, _)) = d {
                if link.history.is_none() || link.history_device.as_deref() != Some(name.as_str()) {
                    let span_ms = self.config.history_seconds.saturating_mul(1000);
                    link.history = Some(History::new(link_series(), self.config.history_step_ms, span_ms));
                    link.history_device = Some(name);
                }
                if let Some(h) = &mut link.history {
                    let values = [rates.map(|r| r.0 as f64), rates.map(|r| r.1 as f64)];
                    h.record(at, link.sequence, &values);
                }
            }
        }
        link.record.clone()
    }

    /// One reading for the history, on its own clock, where the application keeps one.
    pub async fn read_history(&self) {
        if self.keeps_history() {
            self.read_link(true).await;
        }
    }

    /// The answer to `network.history`: the link's history at `now`, or why there is none to give.
    pub fn history(&self, i: HistoryInput, now: u64) -> Result<Value, Error> {
        let stream = i.stream.as_deref().unwrap_or(LINK);
        if stream != LINK {
            return Err(Error::NotFound(format!("{stream} keeps no history: {LINK} is the stream with one")));
        }
        if !self.keeps_history() {
            return Err(Error::Unsupported("the application keeps no history: --history-seconds is 0".into()));
        }
        self.manager()?;
        let link = self.link.lock().unwrap();
        let mut v = match &link.history {
            Some(h) => h.answer(LINK, i.series.as_deref(), i.seconds, i.points, now).map_err(|r| match r {
                Refusal::Invalid(m) => Error::Invalid(m),
                Refusal::NotFound(m) => Error::NotFound(m),
            })?,
            None => {
                // No reading on a network yet: an empty history, at the sequence the stream is at.
                let empty = History::new(link_series(), self.config.history_step_ms, self.config.history_seconds * 1000);
                let mut v = empty.answer(LINK, i.series.as_deref(), i.seconds, i.points, now).map_err(|r| match r {
                    Refusal::Invalid(m) => Error::Invalid(m),
                    Refusal::NotFound(m) => Error::NotFound(m),
                })?;
                v["sequence"] = json!(link.sequence);
                v
            }
        };
        v["schema"] = json!(SCHEMA);
        v["device"] = json!(link.history_device);
        Ok(v)
    }

    /// Reads the link and emits it, while `network.link` flows.
    pub async fn emit_link(&self, u: &impl Acts) -> Result<(), yoke_sdk::base::Error> {
        if !self.linking() {
            return Ok(());
        }
        let record = self.read_link(false).await;
        u.emit(LINK, record.to_string().into_bytes()).await
    }

    fn flag(&self, stream: &str) -> Option<&AtomicBool> {
        match stream {
            STATUS => Some(&self.status_flows),
            DEVICES => Some(&self.devices_flow),
            SCAN => Some(&self.scan_flows),
            LINK => Some(&self.link_flows),
            _ => None,
        }
    }

    /// Sets the status to a body, counting it when it differs from the last, and returns the record to
    /// emit and whether the host went on or off a network; nothing when it is what was last said.
    fn set(&self, body: Value) -> Option<(Value, Option<bool>)> {
        let mut status = self.status.lock().unwrap();
        if status.body == body {
            return None;
        }
        let was = status.body["phase"] == "connected";
        let is = body["phase"] == "connected";
        let known = status.body["phase"] != "unknown";
        status.sequence += 1;
        status.body = body;
        status.at = now_ms();
        Some((status.record(), (known && was != is).then_some(is)))
    }

    /// Reads the devices and says the status again where it changed. The first reading counts as
    /// sequence 1 and reports nothing: the Plugin did not see the host come onto its network.
    pub async fn refresh(&self, u: &impl Acts) -> Result<(), yoke_sdk::base::Error> {
        let Ok(b) = &self.backend else { return Ok(()) };
        self.forget_primary();
        let Ok(devices) = self.list_devices(b.as_ref()).await else { return Ok(()) };
        let mut first = Ok(());
        if let Some((record, moved)) = self.set(standing(&devices)) {
            if self.status_flows.load(Ordering::Relaxed) {
                first = u.emit(STATUS, record.to_string().into_bytes()).await;
            }
            match moved {
                Some(true) => {
                    let d = primary(&devices);
                    let on = d.map(|d| match &d.ssid {
                        Some(ssid) => format!("{} on {ssid}", d.name),
                        None => d.name.clone(),
                    });
                    let line = format!("connected: {}", on.unwrap_or_default());
                    let detail = json!({
                        "schema": SCHEMA, "device": d.map(|d| d.name.clone()),
                        "kind": d.map(|d| d.kind.as_str()), "ssid": d.and_then(|d| d.ssid.clone()),
                    });
                    first = first.and(u.report(CONNECTED, 10, &line, detail).await);
                }
                Some(false) => {
                    let line = "on no network";
                    first = first.and(u.report(DISCONNECTED, 30, line, json!({ "schema": SCHEMA })).await)
                }
                None => {}
            }
        }
        if self.devices_flow.load(Ordering::Relaxed) {
            first = first.and(self.emit_devices(u, &devices, false).await);
        }
        first
    }

    async fn emit_devices(&self, u: &impl Acts, devices: &[bt::Device], always: bool) -> Result<(), yoke_sdk::base::Error> {
        let picture = Value::Array(devices.iter().map(device_json).collect()).to_string();
        {
            let mut last = self.devices.lock().unwrap();
            if !always && *last == picture {
                return Ok(());
            }
            last.clone_from(&picture);
        }
        let devices: Value = serde_json::from_str(&picture).unwrap_or(Value::Null);
        u.emit(DEVICES, json!({ "schema": SCHEMA, "at": now_ms(), "devices": devices }).to_string().into_bytes()).await
    }

    /// The access points the manager has seen, as one sample of `network.scan`.
    pub async fn emit_scan(&self, u: &impl Acts) -> Result<(), yoke_sdk::base::Error> {
        let Ok(b) = &self.backend else { return Ok(()) };
        let Ok(aps) = b.list_access_points(None).await else { return Ok(()) };
        let aps: Vec<Value> = aps.iter().map(access_point_json).collect();
        u.emit(SCAN, json!({ "schema": SCHEMA, "at": now_ms(), "access_points": aps }).to_string().into_bytes()).await
    }

    /// Asks the manager to scan again, while `network.scan` flows.
    pub async fn rescan(&self) {
        if let Ok(b) = &self.backend {
            let _ = b.request_scan(None).await;
        }
    }

    /// A stream was activated: it is given the present picture at once, so that its first sample is not
    /// the next change, and a scan is asked for where it is the access points.
    pub async fn activated(&self, u: &impl Acts, stream: &str) -> Result<(), yoke_sdk::base::Error> {
        let Some(flag) = self.flag(stream) else { return Ok(()) };
        flag.store(true, Ordering::Relaxed);
        match stream {
            STATUS => {
                let record = self.status.lock().unwrap().record();
                u.emit(STATUS, record.to_string().into_bytes()).await
            }
            DEVICES => match &self.backend {
                Ok(b) => match b.list_devices().await {
                    Ok(devices) => self.emit_devices(u, &devices, true).await,
                    Err(_) => Ok(()),
                },
                Err(_) => Ok(()),
            },
            LINK => self.emit_link(u).await,
            _ => {
                self.rescan().await;
                self.emit_scan(u).await
            }
        }
    }

    pub fn stopped(&self, stream: &str) {
        if let Some(flag) = self.flag(stream) {
            flag.store(false, Ordering::Relaxed);
        }
    }

    /// What the manager said changed. Returns whether the access points did, which the caller emits at
    /// its own pace: a signal strength moves many times a second.
    pub async fn on_backend_event(&self, u: &impl Acts, ev: &BackendEvent) -> Result<bool, yoke_sdk::base::Error> {
        match ev {
            BackendEvent::DevicesChanged | BackendEvent::StateChanged => self.refresh(u).await.map(|_| false),
            BackendEvent::AccessPointsChanged => Ok(self.scanning()),
            BackendEvent::Progress(p) => self.on_progress(u, p).await.map(|_| false),
            BackendEvent::Property { .. } => Ok(false),
        }
    }

    /// One step of a connection being made: it becomes the status, with the request it belongs to.
    pub async fn on_progress(&self, u: &impl Acts, p: &bt::ProgressUpdate) -> Result<(), yoke_sdk::base::Error> {
        let error = p.error_code.as_ref().map(|c| json!({ "code": c, "detail": p.error_detail }));
        let body = json!({
            "phase": p.phase.as_str(),
            "request_id": p.request_id,
            "connection": p.connection.as_ref().map(connection_json),
            "error": error,
        });
        match self.set(body) {
            Some((record, _)) if self.status_flows.load(Ordering::Relaxed) => u.emit(STATUS, record.to_string().into_bytes()).await,
            _ => Ok(()),
        }
    }

    /// Answers a question's payload.
    pub async fn answer(&self, query: &str, payload: &[u8]) -> Result<Vec<u8>, Error> {
        let v = match query {
            STATUS => {
                let _: NoInput = input(query, payload)?;
                self.manager()?;
                self.status.lock().unwrap().record()
            }
            DEVICES => {
                let _: NoInput = input(query, payload)?;
                let devices = self.manager()?.list_devices().await?;
                json!({ "schema": SCHEMA, "devices": devices.iter().map(device_json).collect::<Vec<_>>() })
            }
            ACCESS_POINTS => {
                let i: DeviceInput = input(query, payload)?;
                let aps = self.manager()?.list_access_points(i.device.as_deref()).await?;
                json!({ "schema": SCHEMA, "access_points": aps.iter().map(access_point_json).collect::<Vec<_>>() })
            }
            PROFILES => {
                let _: NoInput = input(query, payload)?;
                let profiles = self.manager()?.list_profiles().await?;
                json!({ "schema": SCHEMA, "profiles": profiles.iter().map(profile_json).collect::<Vec<_>>() })
            }
            PERMISSIONS => {
                let _: NoInput = input(query, payload)?;
                let permissions = self.manager()?.permissions().await?;
                let permissions: Vec<Value> = permissions.iter().map(|p| json!({ "action": p.action, "result": p.result })).collect();
                json!({ "schema": SCHEMA, "permissions": permissions })
            }
            LINK => {
                let _: NoInput = input(query, payload)?;
                self.manager()?;
                // The last reading; one is taken now where there is none, carrying no rates yet.
                let last = self.link.lock().unwrap().record.clone();
                if last.is_null() { self.read_link(false).await } else { last }
            }
            HISTORY => {
                let i: HistoryInput = input(query, payload)?;
                self.history(i, now_ms())?
            }
            RADIOS => {
                let _: NoInput = input(query, payload)?;
                let r = self.manager()?.radios().await?;
                json!({
                    "schema": SCHEMA, "networking": r.networking, "wifi": r.wifi, "wifi_hardware": r.wifi_hardware,
                    "wwan": r.wwan, "wwan_hardware": r.wwan_hardware, "connectivity": r.connectivity,
                })
            }
            PROFILE => {
                let i: UuidInput = input(query, payload)?;
                let settings = self.manager()?.profile_settings(&i.uuid).await?;
                json!({ "schema": SCHEMA, "uuid": i.uuid, "settings": settings })
            }
            other => return Err(Error::Invalid(format!("{other} is not a question of {PLUGIN}"))),
        };
        Ok(v.to_string().into_bytes())
    }

    /// Carries a command out, and returns the line it is acknowledged with. The line names what was done
    /// and never what it was done with.
    pub async fn act(&self, command: &str, id: &str, payload: &[u8]) -> Result<String, Error> {
        match command {
            WIFI_SCAN => {
                let i: DeviceInput = input(command, payload)?;
                self.manager()?.request_scan(i.device.as_deref()).await?;
                Ok("a scan was asked for".into())
            }
            WIFI_CONNECT => {
                let i: ConnectInput = input(command, payload)?;
                let security = security(&i.security)?;
                if i.ssid.is_empty() {
                    return Err(Error::Invalid("ssid is empty".into()));
                }
                let b = self.manager()?;
                let ssid = i.ssid.clone();
                let request = bt::WifiConnectRequest {
                    request_id: i.request_id.unwrap_or_else(|| id.to_string()),
                    ssid: i.ssid,
                    security,
                    password: i.password,
                    eap: i.eap.map(Into::into),
                    hidden: i.hidden,
                    save_profile: i.save_profile,
                    device: i.device,
                };
                let uuid = b.connect_wifi(request, self.progress.clone()).await?;
                Ok(format!("connected to {ssid} (profile {uuid})"))
            }
            WIFI_DISCONNECT => {
                let i: DeviceInput = input(command, payload)?;
                self.manager()?.disconnect_wifi(i.device.as_deref()).await?;
                Ok("disconnected".into())
            }
            HOTSPOT_START => {
                let i: HotspotInput = input(command, payload)?;
                let ssid = i.ssid.clone();
                let request = bt::HotspotRequest { ssid: i.ssid, password: i.password, band: i.band, channel: i.channel };
                let uuid = self.manager()?.start_hotspot(request).await?;
                Ok(format!("the hotspot {ssid} is up (profile {uuid})"))
            }
            HOTSPOT_STOP => {
                let _: NoInput = input(command, payload)?;
                self.manager()?.stop_hotspot().await?;
                Ok("the hotspot is down".into())
            }
            PROFILE_ACTIVATE => {
                let i: ActivateInput = input(command, payload)?;
                let request = i.request_id.unwrap_or_else(|| id.to_string());
                let uuid = self.manager()?.activate_profile(&i.uuid, i.device.as_deref(), request, self.progress.clone()).await?;
                Ok(format!("profile {uuid} is active"))
            }
            PROFILE_UPDATE => {
                let i: UpdateInput = input(command, payload)?;
                if i.metered.as_deref().is_some_and(|m| !["yes", "no", "unknown"].contains(&m)) {
                    return Err(Error::Invalid("metered is yes, no or unknown".into()));
                }
                if i.name.as_deref().is_some_and(|n| n.trim().is_empty()) {
                    return Err(Error::Invalid("name is empty".into()));
                }
                let patch = bt::ProfilePatch {
                    name: i.name,
                    autoconnect_priority: i.autoconnect_priority,
                    metered: i.metered,
                    autoconnect: i.autoconnect,
                    password: i.password,
                    eap: i.eap.map(Into::into),
                    ipv4: i.ipv4.map(Into::into),
                    ipv6_disabled: i.ipv6_disabled,
                };
                self.manager()?.update_profile(&i.uuid, patch).await?;
                Ok(format!("profile {} updated", i.uuid))
            }
            PROFILE_FORGET => {
                let i: UuidInput = input(command, payload)?;
                self.manager()?.forget_profile(&i.uuid).await?;
                Ok(format!("profile {} forgotten", i.uuid))
            }
            ETHERNET_APPLY => {
                let i: EthernetInput = input(command, payload)?;
                let uuid = self.manager()?.apply_ethernet(&i.device, i.ipv4.into()).await?;
                Ok(format!("{} configured (profile {uuid})", i.device))
            }
            RADIO_SET => {
                let i: RadioInput = input(command, payload)?;
                if !["wifi", "wwan", "networking"].contains(&i.radio.as_str()) {
                    return Err(Error::Invalid("radio is wifi, wwan or networking".into()));
                }
                self.manager()?.set_radio(&i.radio, i.enabled).await?;
                Ok(format!("{} is {}", i.radio, if i.enabled { "on" } else { "off" }))
            }
            DEVICE_CONNECT => {
                let i: NamedDeviceInput = input(command, payload)?;
                self.manager()?.connect_device(&i.device).await?;
                Ok(format!("{} is being brought up", i.device))
            }
            DEVICE_DISCONNECT => {
                let i: NamedDeviceInput = input(command, payload)?;
                self.manager()?.disconnect_device(&i.device).await?;
                Ok(format!("{} is down", i.device))
            }
            VPN_IMPORT => {
                let i: VpnImportInput = input(command, payload)?;
                if !i.path.starts_with('/') {
                    return Err(Error::Invalid("path is absolute".into()));
                }
                if !std::path::Path::new(&i.path).is_file() {
                    return Err(Error::Invalid(format!("{} is no file", i.path)));
                }
                let kind = vpn_kind(&i.path, i.kind.as_deref())?;
                let uuid = self.manager()?.import_vpn(&kind, &i.path).await?;
                Ok(format!("{kind} imported as profile {uuid}"))
            }
            PROFILE_DEACTIVATE => {
                let i: UuidInput = input(command, payload)?;
                self.manager()?.deactivate_profile(&i.uuid).await?;
                Ok(format!("profile {} is no longer active", i.uuid))
            }
            other => Err(Error::Invalid(format!("{other} is not a command of {PLUGIN}"))),
        }
    }
}

/// Answers a question or carries a command out, and says so on the Session.
pub async fn handle(u: &impl Acts, event: &Event, net: &Net) -> Result<(), yoke_sdk::base::Error> {
    match event {
        Event::Question(q) if QUERIES.contains(&q.r#type.as_str()) => match net.answer(&q.r#type, &q.payload).await {
            Ok(answer) => u.answer(q, answer).await,
            Err(e) => u.fail(q, code(&e), &message(&e)).await,
        },
        Event::Command(c) if COMMANDS.contains(&c.r#type.as_str()) => {
            let job = net.act(&c.r#type, &c.id, &c.payload);
            tokio::pin!(job);
            match tokio::time::timeout(COMMAND_WAIT, &mut job).await {
                Ok(Ok(line)) => u.ack(c, Outcome::Done, &line).await,
                Ok(Err(e)) => u.ack(c, Outcome::Failed, &format!("{}: {}", code(&e), message(&e))).await,
                Err(_) => {
                    let line = format!("still running after {} s: {JOB_FINISHED} says how it ends", COMMAND_WAIT.as_secs());
                    u.ack(c, Outcome::Accepted, &line).await?;
                    let (line, severity, failed) = match job.await {
                        Ok(line) => (line, 10, None),
                        Err(e) => (format!("{}: {}", code(&e), message(&e)), 50, Some(code(&e))),
                    };
                    let detail = json!({ "schema": SCHEMA, "command": c.r#type, "command_id": c.id, "failed": failed });
                    u.report(JOB_FINISHED, severity, &line, detail).await
                }
            }
        }
        _ => Ok(()),
    }
}
