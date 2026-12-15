//! The Plugin against a manager that is not there: a fake backend stands in for NetworkManager, and a
//! recorder for the Core.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use network::backend::types::*;
use network::backend::{BackendEvent, NetworkBackend, NetworkError};
use network::plugin::*;
use serde_json::{json, Value};
use tokio::sync::broadcast;
use yoke_sdk::plugin::{Command, Event, Outcome, Question};

const SECRET: &str = "correct horse battery staple";

fn device(name: &str, kind: DeviceKind, state: DeviceState, gw: Option<&str>) -> Device {
    Device {
        name: name.into(),
        mac: "00:11:22:33:44:55".into(),
        kind,
        state,
        carrier: true,
        ssid: (kind == DeviceKind::Wifi && state == DeviceState::Activated).then(|| "home".to_string()),
        ip4: Some("192.168.1.10/24".into()),
        ip6: None,
        gw: gw.map(Into::into),
        dns: vec![],
        speed_mbps: None,
        managed: true,
        ..Default::default()
    }
}

/// A manager with a loopback and a Wi-Fi device. It records what it is asked, keeps the request of the
/// last connection, and takes a minute to connect to the network `slow`.
struct Fake {
    devices: Mutex<Vec<Device>>,
    /// How many times the devices were listed.
    listed: Mutex<u32>,
    asked: Mutex<Vec<String>>,
    connect: Mutex<Option<WifiConnectRequest>>,
    signals: broadcast::Sender<BackendEvent>,
}

impl Fake {
    fn new() -> Arc<Fake> {
        Arc::new(Fake {
            devices: Mutex::new(vec![
                device("lo", DeviceKind::Loopback, DeviceState::Activated, None),
                device("wlan0", DeviceKind::Wifi, DeviceState::Activated, Some("192.168.1.1")),
            ]),
            listed: Mutex::new(0),
            asked: Mutex::new(vec![]),
            connect: Mutex::new(None),
            signals: broadcast::channel(8).0,
        })
    }
    fn wifi(&self, state: DeviceState) {
        self.devices.lock().unwrap()[1] = device("wlan0", DeviceKind::Wifi, state, Some("192.168.1.1"));
    }
    fn note(&self, what: &str) {
        self.asked.lock().unwrap().push(what.into());
    }
}

#[async_trait]
impl NetworkBackend for Fake {
    fn name(&self) -> &'static str {
        "fake"
    }
    async fn list_devices(&self) -> Result<Vec<Device>, NetworkError> {
        *self.listed.lock().unwrap() += 1;
        Ok(self.devices.lock().unwrap().clone())
    }
    async fn list_access_points(&self, _device: Option<&str>) -> Result<Vec<AccessPoint>, NetworkError> {
        Ok(vec![AccessPoint {
            bssid: "aa:bb:cc:dd:ee:ff".into(),
            ssid: Some("home".into()),
            signal_dbm: -50,
            signal_pct: 80,
            frequency_mhz: 5180,
            channel: 36,
            security: ApSecurity::Wpa2Psk,
            in_use: true,
            hidden: false,
            last_seen_ms: 1,
        }])
    }
    async fn request_scan(&self, _device: Option<&str>) -> Result<(), NetworkError> {
        self.note("scan");
        Ok(())
    }
    async fn connect_wifi(&self, req: WifiConnectRequest, progress: ProgressSink) -> Result<String, NetworkError> {
        if req.ssid == "slow" {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        if req.ssid == "wrong" {
            return Err(NetworkError::AuthFailed);
        }
        let _ = progress
            .send(ProgressUpdate {
                request_id: req.request_id.clone(),
                phase: ProgressPhase::Authenticating,
                connection: None,
                error_code: None,
                error_detail: None,
            })
            .await;
        *self.connect.lock().unwrap() = Some(req);
        Ok("uuid-1".into())
    }
    async fn activate_profile(&self, uuid: &str, _d: Option<&str>, _r: String, _p: ProgressSink) -> Result<String, NetworkError> {
        self.note(&format!("activate {uuid}"));
        Ok(uuid.into())
    }
    async fn disconnect_wifi(&self, _device: Option<&str>) -> Result<(), NetworkError> {
        self.note("disconnect");
        Ok(())
    }
    async fn start_hotspot(&self, _req: HotspotRequest) -> Result<String, NetworkError> {
        Err(NetworkError::Unsupported("hotspot"))
    }
    async fn stop_hotspot(&self) -> Result<(), NetworkError> {
        Ok(())
    }
    async fn list_profiles(&self) -> Result<Vec<Profile>, NetworkError> {
        Ok(vec![])
    }
    async fn update_profile(&self, _uuid: &str, _patch: ProfilePatch) -> Result<(), NetworkError> {
        Ok(())
    }
    async fn forget_profile(&self, uuid: &str) -> Result<(), NetworkError> {
        self.note(&format!("forget {uuid}"));
        Ok(())
    }
    async fn apply_ethernet(&self, _device: &str, _ipv4: Ipv4Config) -> Result<String, NetworkError> {
        Ok("uuid-2".into())
    }
    async fn radios(&self) -> Result<Radios, NetworkError> {
        Ok(Radios { networking: true, wifi: true, wifi_hardware: true, connectivity: "full".into(), ..Default::default() })
    }
    async fn set_radio(&self, radio: &str, enabled: bool) -> Result<(), NetworkError> {
        self.note(&format!("radio {radio} {enabled}"));
        Ok(())
    }
    async fn connect_device(&self, device: &str) -> Result<(), NetworkError> {
        self.note(&format!("up {device}"));
        Ok(())
    }
    async fn disconnect_device(&self, device: &str) -> Result<(), NetworkError> {
        self.note(&format!("down {device}"));
        Ok(())
    }
    async fn deactivate_profile(&self, uuid: &str) -> Result<(), NetworkError> {
        if uuid != "u-9" {
            return Err(NetworkError::NotFound);
        }
        self.note(&format!("deactivate {uuid}"));
        Ok(())
    }
    async fn profile_settings(&self, uuid: &str) -> Result<Value, NetworkError> {
        Ok(serde_json::json!({ "connection": { "uuid": uuid, "id": "home", "autoconnect-priority": 5 } }))
    }
    fn subscribe_signals(&self) -> broadcast::Receiver<BackendEvent> {
        self.signals.subscribe()
    }
}

/// What the Plugin said on the Session, in order.
#[derive(Default)]
struct Core {
    said: Mutex<Vec<String>>,
}

impl Core {
    fn said(&self) -> Vec<String> {
        self.said.lock().unwrap().clone()
    }
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.said.lock().unwrap())
    }
    fn push(&self, line: String) -> Result<(), yoke_sdk::base::Error> {
        self.said.lock().unwrap().push(line);
        Ok(())
    }
}

impl Acts for Core {
    async fn answer(&self, _q: &Question, payload: Vec<u8>) -> Result<(), yoke_sdk::base::Error> {
        self.push(format!("answer {}", String::from_utf8_lossy(&payload)))
    }
    async fn fail(&self, _q: &Question, code: &str, message: &str) -> Result<(), yoke_sdk::base::Error> {
        self.push(format!("fail {code}: {message}"))
    }
    async fn ack(&self, _c: &Command, outcome: Outcome, line: &str) -> Result<(), yoke_sdk::base::Error> {
        self.push(format!("ack {outcome:?}: {line}"))
    }
    async fn report(&self, occurrence: &str, severity: u8, line: &str, detail: Value) -> Result<(), yoke_sdk::base::Error> {
        assert!(detail.get("line").is_none(), "the line is the occurrence's own, and the detail does not repeat it: {detail}");
        self.push(format!("report {occurrence} {severity}: {line}"))
    }
    async fn emit(&self, stream: &str, payload: Vec<u8>) -> Result<(), yoke_sdk::base::Error> {
        self.push(format!("emit {stream} {}", String::from_utf8_lossy(&payload)))
    }
}

/// The manager says its devices changed, as it does whenever they do; what the Plugin says of it is let go.
async fn changed(core: &Core, net: &Net) {
    net.on_backend_event(core, &BackendEvent::DevicesChanged).await.unwrap();
    core.take();
}

fn question(r#type: &str, payload: &str) -> Event {
    Event::Question(Question {
        id: "q-1".into(),
        r#type: r#type.into(),
        payload: payload.as_bytes().to_vec(),
        asker: "channel:desktop".into(),
        deadline: std::time::UNIX_EPOCH,
        chain: "0".repeat(32),
    })
}

fn command(r#type: &str, payload: &str) -> Event {
    Event::Command(Command { id: "c-1".into(), r#type: r#type.into(), payload: payload.as_bytes().to_vec() })
}

/// The JSON a line of the recorder carries after its first two words, or after its first.
fn json_of(line: &str, skip: usize) -> Value {
    serde_json::from_str(line.splitn(skip + 1, ' ').nth(skip).unwrap()).unwrap()
}

#[test]
fn the_manifest_kept_is_the_manifest_declared() {
    assert_eq!(declaration().manifest(), include_str!("../com.yoke.network.yaml"));
}

#[test]
fn every_object_declared_has_one_capability() {
    let d = declaration();
    let objects = d.queries.len() + d.commands.len() + d.streams.len() + d.occurrences.len();
    assert_eq!(d.capabilities.len(), objects);
}

#[tokio::test]
async fn the_status_is_the_device_with_a_gateway_and_never_the_loopback() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    net.refresh(&core).await.unwrap();
    // The first reading is sequence 1, and reports nothing: nobody saw the host come onto its network.
    assert!(core.said().is_empty(), "{:?}", core.said());
    handle(&core, &question(STATUS, ""), &net).await.unwrap();
    let status = json_of(&core.take()[0], 1);
    assert_eq!(status["sequence"], 1);
    assert_eq!(status["phase"], "connected");
    assert_eq!(status["connection"]["device"], "wlan0");
    assert_eq!(status["connection"]["ssid"], "home");
}

#[tokio::test]
async fn a_change_is_counted_once_emitted_where_the_stream_flows_and_reported() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    net.refresh(&core).await.unwrap();

    // Nothing changed: nothing is counted, emitted or reported.
    net.on_backend_event(&core, &BackendEvent::StateChanged).await.unwrap();
    assert!(core.said().is_empty());

    // The stream does not flow: the change is counted and reported, and not emitted.
    fake.wifi(DeviceState::Disconnected);
    net.on_backend_event(&core, &BackendEvent::StateChanged).await.unwrap();
    assert_eq!(core.take(), vec![format!("report {DISCONNECTED} 30: on no network")]);

    // A client that subscribes and then asks: the stream's first sample and the answer are one record.
    net.activated(&core, STATUS).await.unwrap();
    handle(&core, &question(STATUS, ""), &net).await.unwrap();
    let said = core.take();
    let (first, answer) = (json_of(&said[0], 2), json_of(&said[1], 1));
    assert_eq!(first, answer);
    assert_eq!(answer["sequence"], 2);
    assert_eq!(answer["phase"], "disconnected");

    // The stream flows: the next change is emitted with the next sequence, and reported.
    fake.wifi(DeviceState::Activated);
    net.on_backend_event(&core, &BackendEvent::DevicesChanged).await.unwrap();
    let said = core.take();
    assert_eq!(json_of(&said[0], 2)["sequence"], 3);
    assert_eq!(said[1], format!("report {CONNECTED} 10: connected: wlan0 on home"));

    net.stopped(STATUS);
    fake.wifi(DeviceState::Disconnected);
    net.refresh(&core).await.unwrap();
    assert!(core.take().iter().all(|l| !l.starts_with("emit")));
}

#[tokio::test]
async fn the_link_carries_the_signal_and_the_bytes_a_second_with_its_sequence() {
    let fake = Fake::new();
    let core = Core::default();
    // The kernel's counters of wlan0, which the case moves.
    let counted = Arc::new(Mutex::new((1_000u64, 500u64)));
    let read = counted.clone();
    let (net, _steps) =
        Net::with_counters(Ok(fake.clone()), Box::new(move |d: &str| (d == "wlan0").then(|| *read.lock().unwrap())));

    // Asked before it flows: one reading, of the joined access point's signal, with no rate yet.
    handle(&core, &question(LINK, ""), &net).await.unwrap();
    let first = json_of(&core.take()[0], 1);
    assert_eq!((first["sequence"].clone(), first["device"].clone(), first["kind"].clone()), (json!(1), json!("wlan0"), json!("wifi")));
    assert_eq!(first["signal_pct"], 80);
    assert!(first["rx_bytes_per_s"].is_null() && first["tx_bytes_per_s"].is_null());
    // Up already at the first reading: since that reading, and the device's bytes since it came up.
    assert_eq!(first["up_since"], first["at"]);
    assert_eq!((first["rx_bytes"].clone(), first["tx_bytes"].clone()), (json!(1_000), json!(500)));

    // While it flows each reading is emitted, with the bytes a second since the one before.
    net.activated(&core, LINK).await.unwrap();
    core.take();
    tokio::time::sleep(Duration::from_millis(200)).await;
    *counted.lock().unwrap() = (1_000 + 200_000, 500 + 20_000);
    net.emit_link(&core).await.unwrap();
    let said = core.take();
    let next = json_of(&said[0], 2);
    assert!(said[0].starts_with(&format!("emit {LINK}")), "{said:?}");
    assert_eq!(next["sequence"], 3);
    let (rx, tx) = (next["rx_bytes_per_s"].as_u64().unwrap(), next["tx_bytes_per_s"].as_u64().unwrap());
    assert!(rx > 500_000 && rx <= 1_000_000 && tx > 50_000 && tx <= 100_000, "{rx} {tx}");
    // The same connection: the same start, and its bytes grown.
    assert_eq!(next["up_since"], first["up_since"]);
    assert_eq!((next["rx_bytes"].clone(), next["tx_bytes"].clone()), (json!(201_000), json!(20_500)));

    // The question answers the last reading, which a late subscriber joins by.
    handle(&core, &question(LINK, ""), &net).await.unwrap();
    assert_eq!(json_of(&core.take()[0], 1)["sequence"], 3);

    // Stopped, nothing is read or emitted.
    net.stopped(LINK);
    net.emit_link(&core).await.unwrap();
    assert!(core.take().is_empty());
}

#[tokio::test]
async fn a_link_up_again_is_counted_from_then() {
    let fake = Fake::new();
    let core = Core::default();
    let counted = Arc::new(Mutex::new((1_000u64, 500u64)));
    let read = counted.clone();
    let (net, _steps) =
        Net::with_counters(Ok(fake.clone()), Box::new(move |d: &str| (d == "wlan0").then(|| *read.lock().unwrap())));

    // Read as it flows, each emission a reading.
    net.activated(&core, LINK).await.unwrap();
    core.take();
    net.emit_link(&core).await.unwrap();
    let first = json_of(&core.take()[0], 2);

    // Down: no start, no bytes.
    fake.wifi(DeviceState::Disconnected);
    changed(&core, &net).await;
    net.emit_link(&core).await.unwrap();
    let down = json_of(&core.take()[0], 2);
    assert!(down["up_since"].is_null() && down["rx_bytes"].is_null() && down["tx_bytes"].is_null(), "{down}");

    // Up again, the kernel's counters going on: from that reading, and from the counters then.
    tokio::time::sleep(Duration::from_millis(5)).await;
    *counted.lock().unwrap() = (9_000, 4_000);
    fake.wifi(DeviceState::Activated);
    changed(&core, &net).await;
    net.emit_link(&core).await.unwrap();
    let again = json_of(&core.take()[0], 2);
    assert_eq!(again["up_since"], again["at"]);
    assert!(again["up_since"].as_u64() > first["up_since"].as_u64());
    assert_eq!((again["rx_bytes"].clone(), again["tx_bytes"].clone()), (json!(0), json!(0)));

    *counted.lock().unwrap() = (12_000, 4_500);
    net.emit_link(&core).await.unwrap();
    let later = json_of(&core.take()[0], 2);
    assert_eq!(later["up_since"], again["up_since"]);
    assert_eq!((later["rx_bytes"].clone(), later["tx_bytes"].clone()), (json!(3_000), json!(500)));
}

#[tokio::test]
async fn a_passphrase_reaches_the_manager_and_nothing_else() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, mut steps) = Net::new(Ok(fake.clone()));
    let payload = json!({ "ssid": "home", "security": "psk", "password": SECRET }).to_string();
    handle(&core, &command(WIFI_CONNECT, &payload), &net).await.unwrap();
    let request = fake.connect.lock().unwrap().take().unwrap();
    assert_eq!(request.password.as_deref(), Some(SECRET));
    assert_eq!(request.security, ApSecurity::Wpa2Psk);
    // The steps of the connection carry the command's identity where the payload names none.
    assert_eq!(request.request_id, "c-1");
    assert_eq!(core.take(), vec!["ack Done: connected to home (profile uuid-1)".to_string()]);

    // The access point's own security is taken as `network.access-points` says it.
    let wpa3 = json!({ "ssid": "home", "security": "wpa3-psk", "password": SECRET }).to_string();
    handle(&core, &command(WIFI_CONNECT, &wpa3), &net).await.unwrap();
    assert_eq!(fake.connect.lock().unwrap().take().unwrap().security, ApSecurity::Wpa3Psk);
    core.take();

    // Its step becomes the status, with the request it belongs to.
    net.activated(&core, STATUS).await.unwrap();
    core.take();
    let step = steps.recv().await.unwrap();
    net.on_progress(&core, &step).await.unwrap();
    let sample = json_of(&core.take()[0], 2);
    assert_eq!(sample["phase"], "authenticating");
    assert_eq!(sample["request_id"], "c-1");

    // A payload that does not parse is described by where it fails: here the passphrase is a number's
    // place, and the text of the fault would have quoted it.
    for bad in [
        format!(r#"{{"ssid":"home","security":"psk","password":["{SECRET}"]}}"#),
        format!(r#"{{"ssid":"home","security":"psk","password":"{SECRET}","passwrd":"{SECRET}"}}"#),
        format!(r#"{{"ssid":"home","security":"psk","password":"{SECRET}""#),
    ] {
        handle(&core, &command(WIFI_CONNECT, &bad), &net).await.unwrap();
    }
    // A manager that refuses the passphrase says so without it.
    let wrong = json!({ "ssid": "wrong", "security": "psk", "password": SECRET }).to_string();
    handle(&core, &command(WIFI_CONNECT, &wrong), &net).await.unwrap();
    let said = core.take();
    assert_eq!(said.len(), 4);
    assert!(said[..3].iter().all(|l| l.starts_with("ack Failed: invalid: ")), "{said:?}");
    assert_eq!(said[3], "ack Failed: auth_failed: authentication failed");
    assert!(said.iter().all(|l| !l.contains(SECRET)), "{said:?}");
}

#[tokio::test(start_paused = true)]
async fn a_command_still_running_is_accepted_and_its_end_reported() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    let payload = json!({ "ssid": "slow", "security": "open" }).to_string();
    handle(&core, &command(WIFI_CONNECT, &payload), &net).await.unwrap();
    let said = core.said();
    assert!(said[0].starts_with("ack Accepted: still running after 25 s"), "{said:?}");
    assert_eq!(said[1], format!("report {JOB_FINISHED} 10: connected to slow (profile uuid-1)"));
}

#[tokio::test]
async fn the_commands_act_and_say_what_was_done() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    handle(&core, &command(WIFI_SCAN, ""), &net).await.unwrap();
    handle(&core, &command(WIFI_DISCONNECT, "{}"), &net).await.unwrap();
    handle(&core, &command(PROFILE_FORGET, r#"{"uuid":"u-9"}"#), &net).await.unwrap();
    handle(&core, &command(PROFILE_ACTIVATE, r#"{"uuid":"u-9"}"#), &net).await.unwrap();
    handle(&core, &command(HOTSPOT_START, r#"{"ssid":"ap","password":"12345678"}"#), &net).await.unwrap();
    handle(&core, &command(WIFI_CONNECT, r#"{"ssid":"home","security":"wpa9"}"#), &net).await.unwrap();
    assert_eq!(*fake.asked.lock().unwrap(), vec!["scan", "disconnect", "forget u-9", "activate u-9"]);
    assert_eq!(
        core.said(),
        vec![
            "ack Done: a scan was asked for",
            "ack Done: disconnected",
            "ack Done: profile u-9 forgotten",
            "ack Done: profile u-9 is active",
            "ack Failed: unsupported: not supported by backend: hotspot",
            "ack Failed: invalid: security is open, wep, wpa-psk, wpa2-psk, wpa3-psk, wpa-eap, psk or eap",
        ]
    );
}

#[tokio::test]
async fn the_access_points_flow_only_while_asked_for() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    // Not flowing: a change of the access points asks nothing of the caller.
    assert!(!net.on_backend_event(&core, &BackendEvent::AccessPointsChanged).await.unwrap());
    net.activated(&core, SCAN).await.unwrap();
    assert_eq!(*fake.asked.lock().unwrap(), vec!["scan"]);
    let sample = json_of(&core.take()[0], 2);
    assert_eq!(sample["access_points"][0]["ssid"], "home");
    assert_eq!(sample["access_points"][0]["security"], "wpa2-psk");
    assert!(net.on_backend_event(&core, &BackendEvent::AccessPointsChanged).await.unwrap());
    net.stopped(SCAN);
    assert!(!net.scanning());
}

#[tokio::test]
async fn the_devices_are_emitted_whole_and_only_when_they_changed() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    net.refresh(&core).await.unwrap();
    net.activated(&core, DEVICES).await.unwrap();
    assert_eq!(json_of(&core.take()[0], 2)["devices"].as_array().unwrap().len(), 2);
    net.refresh(&core).await.unwrap();
    assert!(core.take().is_empty());
    fake.wifi(DeviceState::Failed);
    net.refresh(&core).await.unwrap();
    let said = core.take();
    assert_eq!(json_of(said.iter().find(|l| l.starts_with("emit network.devices")).unwrap(), 2)["devices"][1]["state"], "failed");
}

#[tokio::test]
async fn with_no_manager_every_question_and_command_is_failed_with_the_reason() {
    let core = Core::default();
    let (net, _steps) = Net::new(Err(NetworkError::Unavailable("no bus".into())));
    net.refresh(&core).await.unwrap();
    handle(&core, &question(DEVICES, ""), &net).await.unwrap();
    handle(&core, &question(STATUS, ""), &net).await.unwrap();
    handle(&core, &command(WIFI_SCAN, ""), &net).await.unwrap();
    let said = core.said();
    assert!(said[0].starts_with("fail unavailable: "), "{said:?}");
    assert!(said[1].starts_with("fail unavailable: "), "{said:?}");
    assert!(said[2].starts_with("ack Failed: unavailable: "), "{said:?}");
}

#[tokio::test]
async fn a_question_takes_no_field_it_does_not_know() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    handle(&core, &question(DEVICES, r#"{"all":true}"#), &net).await.unwrap();
    handle(&core, &question(ACCESS_POINTS, r#"{"device":"wlan0"}"#), &net).await.unwrap();
    let said = core.said();
    assert!(said[0].starts_with("fail invalid: the payload is not what network.devices takes"), "{said:?}");
    assert!(said[1].starts_with("answer "), "{said:?}");
}

#[tokio::test]
async fn the_radios_the_devices_and_a_profile_are_read_and_set() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    handle(&core, &question(RADIOS, ""), &net).await.unwrap();
    handle(&core, &question(PROFILE, r#"{"uuid":"u-9"}"#), &net).await.unwrap();
    handle(&core, &question(DEVICES, ""), &net).await.unwrap();
    let said = core.take();
    let r = json_of(&said[0], 1);
    assert_eq!((r["wifi"].clone(), r["wwan"].clone(), r["connectivity"].clone()), (Value::Bool(true), Value::Bool(false), Value::from("full")));
    assert_eq!(json_of(&said[1], 1)["settings"]["connection"]["autoconnect-priority"], 5);
    assert_eq!(json_of(&said[2], 1)["devices"][1]["managed"], true);

    handle(&core, &command(RADIO_SET, r#"{"radio":"wifi","enabled":false}"#), &net).await.unwrap();
    handle(&core, &command(RADIO_SET, r#"{"radio":"bluetooth","enabled":false}"#), &net).await.unwrap();
    handle(&core, &command(DEVICE_DISCONNECT, r#"{"device":"wlan0"}"#), &net).await.unwrap();
    handle(&core, &command(DEVICE_CONNECT, r#"{"device":"wlan0"}"#), &net).await.unwrap();
    handle(&core, &command(PROFILE_DEACTIVATE, r#"{"uuid":"u-9"}"#), &net).await.unwrap();
    handle(&core, &command(PROFILE_DEACTIVATE, r#"{"uuid":"u-1"}"#), &net).await.unwrap();
    handle(&core, &command(PROFILE_UPDATE, r#"{"uuid":"u-9","metered":"maybe"}"#), &net).await.unwrap();
    handle(&core, &command(PROFILE_UPDATE, r#"{"uuid":"u-9","name":"Home","autoconnect_priority":10,"metered":"yes"}"#), &net).await.unwrap();
    assert_eq!(*fake.asked.lock().unwrap(), vec!["radio wifi false", "down wlan0", "up wlan0", "deactivate u-9"]);
    let said = core.take();
    assert_eq!(said[0], "ack Done: wifi is off");
    assert_eq!(said[1], "ack Failed: invalid: radio is wifi, wwan or networking");
    assert_eq!(said[2], "ack Done: wlan0 is down");
    assert_eq!(said[3], "ack Done: wlan0 is being brought up");
    assert_eq!(said[4], "ack Done: profile u-9 is no longer active");
    assert!(said[5].starts_with("ack Failed: not_found"), "{said:?}");
    assert_eq!(said[6], "ack Failed: invalid: metered is yes, no or unknown");
    assert_eq!(said[7], "ack Done: profile u-9 updated");
}

#[test]
fn a_vpn_file_is_told_by_its_kind_or_its_name() {
    assert_eq!(vpn_kind("/home/a/wg0.conf", None).unwrap(), "wireguard");
    assert_eq!(vpn_kind("/home/a/Office.OVPN", None).unwrap(), "openvpn");
    assert_eq!(vpn_kind("/home/a/office.pcf", Some("vpnc")).unwrap(), "vpnc");
    assert!(vpn_kind("/home/a/office.pcf", None).is_err());
    assert!(vpn_kind("/home/a/wg0.conf", Some("ipsec-by-hand")).is_err());
}

/// A manager whose host reaches its network through `wlan0`, read for a history kept an hour every
/// second, with counters the case moves.
fn kept(fake: &Arc<Fake>) -> (Arc<Net>, Arc<Mutex<(u64, u64)>>) {
    let counted = Arc::new(Mutex::new((0u64, 0u64)));
    let read = counted.clone();
    let config = Config { history_seconds: 3600, history_step_ms: 1000 };
    let (net, _steps) = Net::configured(Ok(fake.clone()), Box::new(move |_d: &str| Some(*read.lock().unwrap())), config);
    (net, counted)
}

async fn history(core: &Core, net: &Net, payload: &str) -> Value {
    handle(core, &question(HISTORY, payload), net).await.unwrap();
    let said = core.take();
    assert!(said[0].starts_with("answer "), "{said:?}");
    json_of(&said[0], 1)
}

#[tokio::test]
async fn the_history_is_off_unless_the_application_keeps_one() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    net.read_history().await;
    handle(&core, &question(HISTORY, "{}"), &net).await.unwrap();
    assert_eq!(core.take(), vec!["fail unsupported: the application keeps no history: --history-seconds is 0".to_string()]);
    // Nothing was read for it: the link's first reading is still to come.
    handle(&core, &question(LINK, ""), &net).await.unwrap();
    assert_eq!(json_of(&core.take()[0], 1)["sequence"], 1);
}

#[test]
fn the_arguments_of_the_history() {
    let args = |a: &[&str]| Config::from_args(a.iter().map(|s| s.to_string()));
    assert_eq!(args(&[]), Config { history_seconds: 0, history_step_ms: 10_000 });
    assert_eq!(args(&["--history-seconds", "21600", "--history-step-ms", "5000"]), Config { history_seconds: 21600, history_step_ms: 5000 });
    assert_eq!(args(&["--history-step-ms", "10"]).history_step_ms, 1000, "a step is at least a second");
    assert_eq!(args(&["--history-seconds", "six"]).history_seconds, 0);
}

#[tokio::test]
async fn the_history_of_the_link_names_its_device_and_joins_the_stream_without_a_gap() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, counted) = kept(&fake);
    // Asked before a reading: empty, of no device yet, at sequence 0.
    let empty = history(&core, &net, "{}").await;
    assert_eq!((empty["sequence"].clone(), empty["device"].clone(), empty["since_ms"].clone()), (json!(0), Value::Null, Value::Null));
    assert_eq!(empty["series"][0]["name"], "rx_bytes_per_s");
    assert_eq!(empty["series"][1]["name"], "tx_bytes_per_s");

    // Three readings of the history's clock, the stream not flowing: the first has no rate yet.
    for step in 1..=3u64 {
        *counted.lock().unwrap() = (step * 100_000, step * 10_000);
        net.read_history().await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let a = history(&core, &net, r#"{"stream":"network.link"}"#).await;
    assert_eq!((a["schema"].clone(), a["stream"].clone(), a["device"].clone()), (json!(1), json!(LINK), json!("wlan0")));
    assert_eq!((a["sequence"].clone(), a["step_ms"].clone()), (json!(3), json!(1000)));
    let rx = a["series"][0]["points"].as_array().unwrap();
    assert_eq!(rx.len(), 2, "the first reading measures nothing yet: {a}");
    assert!(rx.iter().all(|p| p["value"].as_f64().unwrap() > 500_000.0), "{a}");
    assert_eq!(a["series"][0]["unit"], "B/s");

    // A late interface: it subscribes, the stream brings a reading, then it asks. The answer's sequence
    // is the history's last reading; what the stream brings above it is newer, and nothing is missing.
    net.activated(&core, LINK).await.unwrap();
    let joined = json_of(&core.take()[0], 2);
    assert_eq!(joined["sequence"], 4);
    net.read_history().await;
    let a = history(&core, &net, "{}").await;
    assert_eq!(a["sequence"], 5);
    net.emit_link(&core).await.unwrap();
    let next = json_of(&core.take()[0], 2);
    assert_eq!(next["sequence"], 6, "dropped at or below 5, kept above");

    // A series asked for alone, and a stream with no history.
    let tx = history(&core, &net, r#"{"series":["tx_bytes_per_s"],"seconds":60}"#).await;
    assert_eq!(tx["series"].as_array().unwrap().len(), 1);
    handle(&core, &question(HISTORY, r#"{"stream":"network.status"}"#), &net).await.unwrap();
    handle(&core, &question(HISTORY, r#"{"series":["signal_pct"]}"#), &net).await.unwrap();
    handle(&core, &question(HISTORY, r#"{"points":1}"#), &net).await.unwrap();
    handle(&core, &question(HISTORY, r#"{"device":"wlan0"}"#), &net).await.unwrap();
    let said = core.take();
    assert!(said[0].starts_with("fail not_found: network.status keeps no history"), "{said:?}");
    assert!(said[1].starts_with("fail not_found: network.link keeps no series signal_pct"), "{said:?}");
    assert!(said[2].starts_with("fail invalid: points is 1"), "{said:?}");
    assert!(said[3].starts_with("fail invalid: the payload is not what network.history takes"), "{said:?}");
}

#[tokio::test]
async fn a_change_of_device_starts_the_history_again_and_a_moment_off_the_network_does_not() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, counted) = kept(&fake);
    for step in 1..=3u64 {
        *counted.lock().unwrap() = (step * 100_000, step * 10_000);
        net.read_history().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let before = history(&core, &net, "{}").await;
    let since = before["since_ms"].as_u64().unwrap();

    // On no network for a reading: no point, nothing dropped, the sequence counted.
    fake.wifi(DeviceState::Disconnected);
    changed(&core, &net).await;
    net.read_history().await;
    let off = history(&core, &net, "{}").await;
    assert_eq!((off["device"].clone(), off["since_ms"].clone(), off["sequence"].clone()), (json!("wlan0"), json!(since), json!(3)));
    assert_eq!(off["series"][0]["points"].as_array().unwrap().len(), 2);

    // Back through the same device: the history goes on, with a gap.
    tokio::time::sleep(Duration::from_millis(20)).await;
    fake.wifi(DeviceState::Activated);
    changed(&core, &net).await;
    net.read_history().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    *counted.lock().unwrap() = (500_000, 50_000);
    net.read_history().await;
    let back = history(&core, &net, "{}").await;
    assert_eq!((back["device"].clone(), back["since_ms"].clone(), back["sequence"].clone()), (json!("wlan0"), json!(since), json!(6)));
    assert_eq!(back["series"][0]["points"].as_array().unwrap().len(), 3);

    // Through a cable instead: the history starts again at the change, of the new device.
    tokio::time::sleep(Duration::from_millis(20)).await;
    {
        let mut devices = fake.devices.lock().unwrap();
        devices[1] = device("wlan0", DeviceKind::Wifi, DeviceState::Disconnected, None);
        devices.push(device("eth0", DeviceKind::Ethernet, DeviceState::Activated, Some("192.168.1.1")));
    }
    changed(&core, &net).await;
    net.read_history().await;
    let cable = history(&core, &net, "{}").await;
    assert_eq!((cable["device"].clone(), cable["sequence"].clone()), (json!("eth0"), json!(7)));
    assert!(cable["since_ms"].as_u64().unwrap() > since, "since_ms moves to the change: {cable}");
    assert!(cable["series"][0]["points"].as_array().unwrap().is_empty(), "nothing of wlan0 is kept: {cable}");
}

#[tokio::test]
async fn with_no_manager_the_history_is_unavailable() {
    let core = Core::default();
    let config = Config { history_seconds: 3600, history_step_ms: 1000 };
    let (net, _steps) = Net::configured(Err(NetworkError::Unavailable("no bus".into())), kernel_counters(), config);
    net.read_history().await;
    handle(&core, &question(HISTORY, ""), &net).await.unwrap();
    assert!(core.take()[0].starts_with("fail unavailable: "));
}

#[tokio::test]
async fn the_link_is_read_without_listing_the_devices_until_the_manager_says_they_changed() {
    let (fake, core) = (Fake::new(), Core::default());
    let (net, _steps) = Net::new(Ok(fake.clone()));
    let listed = || *fake.listed.lock().unwrap();
    net.refresh(&core).await.unwrap();
    net.activated(&core, LINK).await.unwrap();
    for _ in 0..5 {
        net.emit_link(&core).await.unwrap();
    }
    assert_eq!(listed(), 1, "the refresh's own");
    core.take();

    fake.wifi(DeviceState::Disconnected);
    changed(&core, &net).await;
    net.emit_link(&core).await.unwrap();
    assert_eq!(json_of(&core.take()[0], 2)["device"], Value::Null);
    assert_eq!(listed(), 2);
}
