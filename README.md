# CKB-Discovery
This is a re-implementation of the CKB-Node-Probe project, Contains 3 module:

## Discovery

This is a dialer/probe module, used to dial/find reachable peers. It won't dial reachable peers directly, instead it will receive peer info from MQTT channel `peer/needs_dial`, and dial for that.
(Except bootnodes)


## Marci

This is the center that controls which peer should be called, which peer should be treated as online and so on.
Think it as a broadcaster and msg channel guider.

## Exposed

The frontend queries `GET /peer` (also available at `/`). For example,
`/peer?network=main&offline_timeout=10080&unknown_offline_timeout=10080`
returns mainnet peers seen within the last seven days.

| Query parameter | Applies to | Default in minutes | Environment override |
| --- | --- | ---: | --- |
| `offline_timeout` | Identified peers (`online` or `online2`) | 43200 | `MARCI_DEFAULT_TIMEOUT` |
| `unknown_offline_timeout` | Unknown peers only | 1440 | `MARCI_DEFAULT_UNKNOWN_TIMEOUT` |

The service filters the cached network snapshot for each request. A peer is
included if its last sighting is at most the specified number of minutes old,
measured in whole seconds. Zero selects peers seen in the current second.
Missing or future timestamps are excluded. A longer window cannot restore
entries that have already expired in Redis.


## How to start

First, you'll need to cp .env.example and modify the value to secure your MQTT and Reidis.

For the data center, run `docker-compose up -d`, it will:
1. start a MQTT service, expose at `1883`&`1884`
2. start a Redis server, expose at `6379`
3. start the expose server(query api service), expose at 1800
4. start marci service


If you want to run a dialer, run `docker build . -t ckb-discovery && docker run --restart always --name ckb-discovery -e MQTT_URL="mqtt://54.255.71.126:1883" -d ckb-discovery`

Remember to replace `127.0.0.1` with the data center ip.