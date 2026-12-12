# network

A Yoke Plugin that reads and drives the host's network through NetworkManager, with connman as a
fallback: the connection, the devices, the Wi-Fi networks in range, the saved profiles, a hotspot.

| | |
| --- | --- |
| questions | `network.status` (the connection, with its sequence), `network.devices`, `network.access-points`, `network.profiles`, `network.permissions`, `network.link` (the last reading of the link, with its sequence), `network.radios` (networking, Wi-Fi, mobile broadband, and what the host reaches), `network.profile` `{uuid}` (a profile's settings, every section, no secret), `network.history` `{stream?, series?, seconds?, points?}` (the link's recent history, where the application keeps one) |
| commands | `network.wifi.scan`, `network.wifi.connect`, `network.wifi.disconnect`, `network.wifi.hotspot.start`, `network.wifi.hotspot.stop`, `network.profiles.activate`, `network.profiles.update`, `network.profiles.forget`, `network.profiles.deactivate`, `network.ethernet.apply`, `network.radio.set` `{radio, enabled}`, `network.device.connect` `{device}`, `network.device.disconnect` `{device}`, `network.vpn.import` `{path, kind?}` |
| streams | `network.status`: every change of the connection and every step of one being made, none lost; `network.devices`: the devices, whole, at every change; `network.scan`: the access points in range, the manager asked to scan only while it flows; `network.link`: every 2 s while it flows, the device the host is on its network through, the signal of the access point it is joined to, the bytes a second it receives and sends, and since when the link is up through it (`up_since`, ms) with the bytes it received and sent since (`rx_bytes`, `tx_bytes`) — up already at the unit's first reading, since that reading, with the device's bytes since it came up |
| occurrences | `network.connected` (10), `network.disconnected` (30), `network.job.finished` when a command acknowledged as still running ends |

Every payload is JSON and states `schema`. A question takes `{}`, `network.access-points` an optional
`device`. A command's payload is the object its fields name; `network.wifi.connect` takes `ssid`,
`security` (`open`, `wep`, `wpa-psk`, `wpa2-psk`, `wpa3-psk`, `wpa-eap`, or `psk` and `eap`), `password`
or `eap`, and optionally `hidden`, `save_profile`, `device` and a `request_id` the steps on
`network.status` carry.

Every occurrence carries its sentence for a person as its line, and its facts as JSON in its detail — the device, the network, the
command — which is what an interface client receives.

**An interface that attaches late** subscribes to `network.status`, then asks it, and drops what the
stream brings at or below the sequence it was answered with; `network.link` is joined the same way.

**A secret is handed to the manager and written nowhere**: no passphrase reaches a log line, an
acknowledgement or a failure's message.

Nothing is granted by declaring it: an operator grants the capabilities the Manifest names, one for
each question, command, stream and occurrence, and polkit still decides what the account may do with
NetworkManager — `network.permissions` says what it allows. `plugin/policy/network.rules.example` is a
rule for an account that runs the Core as a service.

`plugin/src/bin/netctl.rs` is a command-line client of the backend alone, with no Core.

Take it into an application with `yoke-compose add plugin https://github.com/yoke-project/yoke-plugin-network@<tag>`.
Build it with `yoke-compose build`, and try it from `try/`, which holds an application and a panel for it.

Licensed under the Apache License 2.0.

## The recent history of the link

**Where the application asks for it, the link keeps its recent history in memory, and never on disk**:
every reading for the last 15 minutes, then one point a minute holding the mean, the minimum and the
maximum, back to `--history-seconds`. It is **off by default** (`--history-seconds` 0): kept, it is a
wake-up where there is none, since the link is otherwise read only while `network.link` flows. On, the
link is read every `--history-step-ms` (10000; at least 1000) whether or not anyone watches, and each
such reading's bytes a second are the mean over that step. Nothing is written anywhere, and a history
starts again with the unit. Six hours at a reading every 10 s hold about 13 KiB.

The history holds two **series**, named as `network.link`'s frame names them, in bytes a second:
`rx_bytes_per_s` and `tx_bytes_per_s`.

`network.history` takes optionally `stream` (`network.link`, the one stream with a history), `series`
(the names wanted; all when absent), `seconds` (the span back from now; all that is kept when absent) and
`points` (at most how many points a series, 2 to 10,000). It answers

    {"schema": 1, "stream": "network.link", "device": "wlan0", "sequence": 2160, "since_ms": …,
     "step_ms": 10000, "series": [{"name": "rx_bytes_per_s", "unit": "B/s",
     "points": [{"at_ms": …, "value": 48211}, …]}, …]}

oldest first. A point that stands for one reading holds `at_ms` and `value`; one that stands for several —
a minute of the older readings, or points folded together — holds their mean as `value`, and `min` and
`max`. Where fewer points are asked than are kept, the span is cut into that many equal lengths of time
and each is folded into one point. A reading that measures nothing yet — the first on a device — gives no
point. `since_ms` is the oldest moment kept; `step_ms` is how often the history reads.

**The history is of one device**, the one the host reaches its network through, which the answer names
as `device` (`null` until the host was seen on a network). When that device changes — the cable left for
Wi-Fi — the history kept is dropped and a new one starts at the change: `device` names the new one, and
`since_ms` moves to the change. A reading that finds the host on no network keeps no point and drops
nothing: back through the same device, the history goes on with a gap.

**An interface that opens a chart** subscribes to `network.link`, then asks `network.history`, and drops
what the stream brings at or below the `sequence` the history was answered with: every reading counts in
one sequence, the history's and the stream's alike, so the two join with no reading lost and none twice.
The stream then brings a reading every 2 s, closer than the history's step.

A history the application keeps none of is failed as `unsupported`; a stream other than `network.link`,
or a series the history does not keep, as `not_found`; a payload it cannot read, as `invalid`; with no
network manager, as `unavailable`.

## Arguments

The application sets among the unit's arguments `--history-seconds` (0, no history) and
`--history-step-ms` (10000), and grants `query.network.history.answer` where it asks the history.

## What 0.4.0 adds

**Every device, whatever its kind.** `network.devices` names Wi-Fi, Ethernet, Bluetooth, mobile broadband,
bridges, bonds, VLANs, tunnels, WireGuard, virtual Ethernet and Wi-Fi Direct devices by their kind, and
states of each its driver, its MTU, the profile active on it (`connection`, `connection_uuid`), whether the
manager manages it and brings it up on its own, and its IPv6 address — a global one before a link-local one.
A profile states the device it is active on as `active_on`, and its last use as `last_used_unix`.

**The radios.** `network.radios` states whether networking, the Wi-Fi and mobile broadband are on, whether
a hardware switch holds the Wi-Fi or the modem off, and the manager's connectivity — `full`, `limited`,
`portal`, `none` or `unknown`. `network.radio.set` turns `wifi`, `wwan` or `networking` on or off.

**A device by itself.** `network.device.connect` brings a device up with the best profile the manager has
for it; `network.device.disconnect` takes it down and keeps it down until it is asked up again.
`network.profiles.deactivate` takes a profile down where it is active, and fails as `not_found` where it
is not.

`network.vpn.import` makes a VPN's file a profile, through `nmcli connection import`, which hands it to the
manager's plugin of its kind: `.conf` is WireGuard's and `.ovpn` OpenVPN's, otherwise `kind` says which
(`wireguard`, `openvpn`, `vpnc`, `openconnect`, `pptp`, `l2tp`, `strongswan`; the manager's plugin for it
installed). The profile is then listed as `vpn` or `wireguard`, and taken up and down as any profile.

**A profile whole.** `network.profile` gives a profile's settings as the manager holds them, section by
section; the manager's `GetSettings` never carries a secret, and the Plugin never asks for one there.
`network.profiles.update` also takes `name`, `autoconnect_priority` and `metered` (`yes`, `no`,
`unknown`).

With ConnMan, the new questions and commands fail as `unsupported`.

