# The watch

| | |
| --- | --- |
| **Feature** | this Plugin against what Yoke last published |
| **Planning item** | yoke-project/yoke-plugin-network#1 |

## yoke-plugin-network:the-watch.01 — built and taken by the newest release of Yoke, the Plugin runs under its Core and answers its status

| Field | Value |
| --- | --- |
| **Cites** | specs/95.40 |
| **Level** | L3 |
| **Method** | check |
| **Not applicable in** | — |
| **Label** | blocking |
| **Precondition** | the newest published programs of Yoke; NetworkManager or not |
| **Action** | build the Plugin, take it into `try/`, run it, grant `network.status` and ask it |
| **Expected** | the instance comes up; the question is answered with a sequence where a manager runs, and failed as `unavailable` where none does |

## yoke-plugin-network:the-watch.02 — the panel in `try/ui`, built against the published library, attaches to the instance with no screen

| Field | Value |
| --- | --- |
| **Cites** | specs/70.9 · arch/90-sdks/07 §What each one is |
| **Level** | L3 |
| **Method** | check |
| **Not applicable in** | — |
| **Label** | blocking |
| **Precondition** | the instance of `.01`, running; X under Xvfb, and Slint's software renderer |
| **Action** | build the panel in `try/ui` and run it on the application's channel `panel` of that instance |
| **Expected** | within 60 s the panel says *Attached* — the window it draws and its stderr say the same — so a Slint panel written with the Rust interface library opens a Session on the published contract and reads its opening |

## yoke-plugin-network:the-watch.03 — with a history asked for, the Plugin answers the link's recent history, joined to the stream by its sequence

| Field | Value |
| --- | --- |
| **Cites** | specs/95.40 |
| **Level** | L3 |
| **Method** | check |
| **Not applicable in** | — |
| **Label** | blocking |
| **Precondition** | the instance of `.01`, running, its unit given `--history-seconds 3600 --history-step-ms 1000` when the Plugin is taken; NetworkManager or not |
| **Action** | grant `network.history`, restart the unit, let it read for a few seconds, and ask the history |
| **Expected** | where a manager runs, the answer states `stream` `network.link`, a sequence above zero, `step_ms` 1000 and the series `rx_bytes_per_s` and `tx_bytes_per_s`; where none does, the question is failed as `unavailable` |
