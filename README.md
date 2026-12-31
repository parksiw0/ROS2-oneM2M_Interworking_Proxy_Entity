# ROS 2 ↔ oneM2M Interworking Proxy Entity

The Interworking Proxy Entity (IPE) connects ROS 2 nodes to a oneM2M Common Services Entity (CSE).
It discovers topics, services, and actions on the ROS graph and registers as a oneM2M Application
Entity (AE). A oneM2M application can read sensor data, call a ROS service, or send and cancel
an action goal. ROS nodes can also call services and actions handled by a oneM2M application.

The IPE uses **TR-0079 Approach A**. It preserves ROS namespaces as nested oneM2M containers
and stores JSON in content instances (CINs). For example, a message on `/demo/count` appears
under `<AE>/d1/topics/demo/count/data`. Its decoded content has the original ROS fields,
such as `{"data": 42}`.

[Compatibility](#compatibility) · [Quick start](#quick-start) · [Configuration](#configuration) · [Interface mapping](#interface-mapping) · [Topic QoS](#topic-qos)

## Compatibility

| Component | Supported setup |
| --- | --- |
| Runtime | ROS 2 Humble on Linux. The native setup below uses Ubuntu 22.04 and Python 3.10. |
| DDS middleware | Fast DDS (`rmw_fastrtps_cpp`) or Cyclone DDS (`rmw_cyclonedds_cpp`) |
| oneM2M | HTTP or MQTT, verified with [tinyIoT](https://github.com/parksiw0/tinyIoT/tree/feature/node) |
| IPE state and retry queue | PostgreSQL (default) or SQLite, independent of the CSE database |
| Deployment | Native Python or Docker with the included [Dockerfile](Dockerfile) |

Install the ROS interface packages used by your nodes in the IPE environment. For example,
TurtleBot3 interfaces require `ros-humble-turtlebot3-msgs`. Source any workspace that provides
custom interfaces before starting the IPE. For services and actions, use the same DDS
implementation on both sides. In mixed DDS deployments, topics can work while service calls time out.

| Interface | D1 · ROS 2 provides the interface | D2 · oneM2M provides the interface |
| --- | --- | --- |
| Topic | The IPE subscribes and writes each message to the CSE. | The IPE reads new CINs and publishes ROS messages. |
| Service | The IPE calls an existing ROS server for the requesting AE. | The IPE hosts a ROS server and forwards calls to a responding AE. |
| Action | The IPE sends goals to an existing ROS server and records progress. | The IPE hosts a ROS action server and relays goals, feedback, cancellations, and results. |

## Quick start

This example sends an integer from ROS 2 to a local tinyIoT CSE over HTTP. It uses SQLite
for the IPE and requires no robot or PostgreSQL server. Start tinyIoT with CSE base `TinyIoT`
at `http://127.0.0.1:3000`. The CSE must allow AE registration and client-assigned CIN names.

### 1. Install the IPE

Run these commands from the repository root. The native setup requires ROS 2 Humble,
`python3-venv`, and `std_msgs`. The virtual environment uses system packages so it can import `rclpy`.

```bash
source /opt/ros/humble/setup.bash
python3 -m venv --system-site-packages .venv
source .venv/bin/activate
python3 -m pip install --upgrade pip
python3 -m pip install -e .
```

### 2. Configure a single topic

In [config.py](config.py), change the **existing** `OBSERVE_ONLY` assignment near the top
to `True` before Python builds `CONFIG`. Keep `RUN_MODE = "run"` and `RESET_AE = False`.
Set the following entries in `CONFIG`, leaving other settings at their defaults.

| Entry | Value for this example |
| --- | --- |
| `CONFIG["storage"]["backend"]` | `"sqlite"` |
| `CONFIG["discovery"]["domain_id"]` | `76` |
| `CONFIG["discovery"]["allow"]` | `["/demo/count"]` |
| `CONFIG["notification_server"]["host"]` | `"127.0.0.1"` |

### 3. Start the publisher and bridge

In a second terminal, publish one message per second. Keep the publisher running during discovery.

```bash
source /opt/ros/humble/setup.bash
export ROS_DOMAIN_ID=76 ROS_LOCALHOST_ONLY=1
ros2 topic pub -r 1 /demo/count std_msgs/msg/Int32 '{data: 42}'
```

Back in the first terminal, start the bridge with the virtual environment active.

```bash
export ROS_LOCALHOST_ONLY=1
python3 main.py
```

Wait for `IPE running` and at least one published message. In a third terminal, retrieve
the latest CIN from the CSE and decode its `con` field.

```bash
curl -fsS -H 'X-M2M-Origin: Cros2-ipe' -H "X-M2M-RI: read-$(date +%s%N)" \
  -H 'X-M2M-RVI: 3' http://127.0.0.1:3000/TinyIoT/ros2-ipe/d1/topics/demo/count/data/la \
  | python3 -c 'import json, sys; print(json.loads(sys.stdin.read())["m2m:cin"]["con"])'
```

The expected output is `{"data": 42}`. Press Ctrl+C in the bridge and publisher terminals to stop them.

To connect a robot on another host, run `unset ROS_LOCALHOST_ONLY`, match the robot's DDS
domain, and replace the example topic filter with the interfaces you want to expose.
In a new terminal, source `/opt/ros/humble/setup.bash` and `.venv/bin/activate` before running
`python3 main.py` again.

## Configuration

Edit [config.py](config.py) and restart the IPE to apply changes. Run `python3 main.py`
without arguments. The IPE reads the domain and middleware settings from this file.
For example, `discovery.domain_id` refers to `CONFIG["discovery"]["domain_id"]` and
defaults to `30`. It overrides the shell's `ROS_DOMAIN_ID` for the IPE process.

### Startup and discovery

| Setting | Effect |
| --- | --- |
| `RUN_MODE = "discover"` | List ROS interfaces and types, then exit. |
| `RUN_MODE = "explain"` | Preview the resolved paths, directions, and QoS without provisioning the CSE. |
| `RUN_MODE = "bootstrap"` | Register the AE, discover interfaces, provision CSE resources, then exit. |
| `RUN_MODE = "run"` | Start the bridge and follow ROS graph changes. |
| `USE_DOCKER = True` | Build or reuse `ipe:humble` and run with host networking and IPC. The launcher mounts the repository at `/ws`. |
| `OBSERVE_ONLY = True` | Disable topic commands and D1 service and action calls by default. Review explicit overrides and keep the D2 server lists empty for a read-only deployment. |

The default `OBSERVE_ONLY = False` enables control for eligible interfaces. Use `"explain"`
to review the selected interfaces before connecting to hardware.

> **Keep `RESET_AE = False` to preserve data.** Setting it to `True` requests deletion of
> the existing AE and its children before `run` or `bootstrap`.

The default `discovery.mode` is `"auto-expose"`. Use `allow` and `deny` to filter discovered
names, for example `["/robot1/**"]`. Explicit names in `CONFIG["bridge"]` take precedence
over these filters. Use `"config-only"` for a fixed list with a name and type for each interface.

Leave `discovery.rmw_implementation` empty for automatic DDS selection. If several vendors
are present, select one explicitly. For Cyclone DDS, `discovery.ros_peer` can specify a peer IP.
Graph events trigger updates immediately. The default `refresh_sec` of 5 adds a periodic recheck.

### CSE connection and storage

- **HTTP** uses `CONFIG["cse"]["endpoint"]` for the CSE address and `cse_base` for its resource name.
  For a remote CSE, set `CONFIG["cse"]["poa"]` to the IPE callback URL reachable from the CSE,
  for example `"http://192.168.1.20:5050"`. Bind `notification_server.host` to a reachable local
  address. The HTTP listener exposes `/healthz` for reachability and `/diag` for bindings and queues.
- **MQTT** requires `python3 -m pip install -e ".[mqtt]"` for native installs. Set `cse.protocol`
  to `"mqtt"` and configure `cse.mqtt.host`, `port`, and `client_id`. Supply the CSE identifier
  in `cse.cse_id`. For the tinyIoT example, `cse_id` is `"tinyiot"` and `cse_base` is `"TinyIoT"`.
  When both clients use a local broker, use `localhost` for the IPE and `127.0.0.1` for tinyIoT
  so tinyIoT opens a separate notification connection.
- **PostgreSQL** uses `storage.dsn` and `storage.schema`. Create the database and grant the IPE
  user permission to create the schema and tables. The default password file is
  `.ipe-postgres-password` next to `config.py`. Keep credentials out of version control.
- **SQLite** uses `storage.state_db`, which defaults to `ipe_state.db`. Keep this file across
  restarts to recover pending deliveries.

## Interface mapping

Each interface has a `meta` container for its type and availability. The IPE writes a new
metadata CIN when an interface becomes `AVAILABLE` or `UNAVAILABLE`.

| Path below the AE | Child containers | Content |
| --- | --- | --- |
| `{d1,d2}/topics/<name>` | `meta`, `data` | ROS message fields as JSON |
| `{d1,d2}/services/<name>` | `meta`, `req`, `res` | A UUID v4 `requestID` and `data`, or `error` on failure |
| `{d1,d2}/actions/<name>` | `meta`, `greq`, `gres`, `stat`, `fbck`, `creq`, `cres`, `rslt` | Goal requests and replies, status snapshots, feedback, cancellation, and results |

D2 services and actions require an explicit server entry and a responding AE. For example,
add the following after the `CONFIG` dictionary to expose a ROS service. Replace `CBuilding`
with the identifier of the AE that handles the requests.

```python
CONFIG["d2"]["services"] = [
    {
        "name": "/building/set_light",
        "type": "std_srvs/srv/SetBool",
        "responder": "CBuilding",
        "timeout_ms": 5000,
    }
]
```

The AE reads `d2/services/building/set_light/req` and writes a reply with the same `requestID`
to `d2/services/building/set_light/res`. Restrict writes to the response containers with CSE
access policies. For actions, use `CONFIG["d2"]["actions"]` with an action type and separate
`goal_timeout_ms`, `cancel_timeout_ms`, and `result_timeout_ms` values.

## Topic QoS

The IPE applies QoS to ROS endpoints and publishes policy information in `meta`.
Use `CONFIG["qos_profiles"]` for reusable profiles and `CONFIG["bridge"]["topics"]` for
per-topic overrides. Observation starts from `sensor_data` and adapts to discovered publishers.
The default command profile is `command`.

| Policy | IPE behavior |
| --- | --- |
| Reliability | Queue reliable samples persistently for retries. Attempt best-effort delivery once. |
| Durability | Apply `VOLATILE` or `TRANSIENT_LOCAL` on DDS and guard against replaying old commands. |
| History | Set the `data` container's `mni` to the `KEEP_LAST` depth or the configured `history_keep_all_limit` for `KEEP_ALL`. |
| Deadline | Report missed deadlines when the selected middleware exposes the event. |
| Lifespan | Set CIN expiration (`et`) and check freshness before retries or ROS publication. |
| Liveliness | Monitor DDS liveliness events and support `AUTOMATIC` and `MANUAL_BY_TOPIC`. |

Set `policy.qos_strictness` to `"reject"` (default) to refuse incompatible observation QoS
or `"demote"` to adapt it to the publisher. For `MANUAL_BY_TOPIC`, specify a compatible
finite `liveliness_lease_duration_ms`. The IPE also checks `defaults.topic_command.command.max_age_ms`
before publishing commands. The default age limit is 5 seconds.

## Project structure

| Path | Purpose |
| --- | --- |
| [main.py](main.py) · [config.py](config.py) | Launcher and deployment settings |
| [adapter](src/ipe/adapter/) | ROS 2 endpoints, message conversion, and DDS selection |
| [core](src/ipe/core/) · [qos](src/ipe/qos/) | Message processing, goal tracking, and QoS policies |
| [onem2m](src/ipe/onem2m/) | HTTP and MQTT clients, CSE resources, and notifications |
| [runtime](src/ipe/runtime/) | Discovery, interface mapping, persistent state, and recovery |

## License

[BSD 3-Clause](LICENSE)
