# ROS 2 ↔ oneM2M IPE

ROS 2의 토픽·서비스·액션을 자동 발견하고 oneM2M CSE와 연결하는 브리지입니다.
토픽 데이터를 oneM2M 리소스로 저장하고, oneM2M 요청을 ROS 2 토픽 발행·서비스 호출·액션 실행으로 전달합니다.

실행 설정은 [config.py](config.py)에서 관리하며, 변경한 값은 IPE를 다시 시작하면 적용됩니다.

## 실행 환경

- Python 3.10 이상, ROS 2 Humble, Fast DDS 또는 Cyclone DDS
- oneM2M CSE(tinyIoT), HTTP 또는 MQTT 통신
- PostgreSQL 또는 SQLite 상태 저장소

연결할 ROS 인터페이스의 메시지·서비스·액션 타입 패키지가 IPE 실행 환경에도 설치되어 있어야 합니다.
TurtleBot3를 사용하는 경우 `ros-humble-turtlebot3-msgs`가 필요합니다.

## 실행

1. ROS 2 로봇과 oneM2M CSE를 실행합니다.
2. `config.py`에서 CSE 주소, 로봇과 동일한 DDS 도메인, 상태 DB 접속 정보를 설정합니다.
3. 저장소 루트에서 의존성을 설치하고 실행합니다.

```bash
source /opt/ros/humble/setup.bash
python3 -m venv --system-site-packages .venv
source .venv/bin/activate
python3 -m pip install --upgrade pip
python3 -m pip install -e .
python3 main.py
```

가상환경 생성에는 `python3-venv`가 필요합니다. 이후 실행할 때는 ROS 2 환경과 `.venv`를 활성화한 뒤
`python3 main.py`를 실행합니다.

Docker로 실행하려면 `config.py`의 `USE_DOCKER = True`를 설정하고 같은 명령을 실행합니다.
기본 이미지 `ipe:humble`은 없거나 Dockerfile이 변경되면 자동으로 빌드됩니다.
MQTT를 사용하려면 `python3 -m pip install -e ".[mqtt]"`로 추가 의존성을 설치하고 CSE·MQTT 접속 정보를 설정합니다.

## 설정

| 항목 | 용도 |
|---|---|
| `RUN_MODE` | `run`: 브리지 실행, `discover`: ROS graph 조회, `explain`: 연결 계획 출력, `bootstrap`: CSE 리소스 초기 구성 |
| `OBSERVE_ONLY` | `True`이면 기본 토픽 명령·서비스·액션 제어 비활성화 |
| `CONFIG["cse"]` | 통신 방식, CSE 주소·이름, AE, HTTP·MQTT 접속 정보 |
| `CONFIG["discovery"]` | DDS 도메인, RMW 구현, 인터페이스 허용·제외 규칙, 재발견 주기 |
| `CONFIG["storage"]` | 상태 DB와 영속 대기열 설정 |
| `CONFIG["qos_profiles"]` | 이름으로 재사용하는 QoS 프로파일 |
| `CONFIG["defaults"]` | 토픽·서비스·액션의 기본 QoS와 제어 정책 |
| `CONFIG["bridge"]` | 개별 인터페이스에 적용할 예외 규칙 |
| `CONFIG["policy"]` | QoS 호환성 처리, 보관 상한, 신선도·이벤트 정책 |

기본 상태 DB는 PostgreSQL입니다. SQLite를 사용하려면 `CONFIG["storage"]["backend"] = "sqlite"`로 설정하고
`state_db`에 파일 경로를 지정합니다. PostgreSQL 접속 정보와 비밀번호 파일 경로도 `config.py`에서 관리합니다.

## QoS 적용

토픽의 관찰(`observe`) 방향은 ROS 2 → oneM2M, 명령(`command`) 방향은 oneM2M → ROS 2입니다.
관찰 QoS를 생략하면 `sensor_data` 프로파일을 기준으로 발견한 publisher QoS에 맞춰 자동 조정합니다.
개별 규칙에서 명시한 필드는 요청값으로 유지하며, 명령 기본 QoS는 `command` 프로파일을 사용합니다.

| 정책 | 적용 방식 |
|---|---|
| RELIABILITY | DDS의 BEST_EFFORT·RELIABLE을 적용합니다. RELIABLE 샘플은 CSE 전송 전에 영속 대기열에 기록하고 실패 시 재시도합니다. BEST_EFFORT 샘플은 한 번 전송합니다. |
| DURABILITY | DDS의 VOLATILE·TRANSIENT_LOCAL을 적용합니다. DDS Writer 캐시와 CSE 리소스 저장은 각각 별도로 유지됩니다. |
| HISTORY | 데이터 container(CNT)의 `mni`를 KEEP_LAST의 `depth` 또는 KEEP_ALL의 `history_keep_all_limit`으로 설정합니다. 기본 `latest` CNT에도 적용합니다. |
| DEADLINE | 실제 DDS deadline 위반 이벤트를 상태 contentInstance(CIN)에 기록합니다. |
| LIFESPAN | 유효한 DDS 발행 시각을 기준으로 데이터 CIN의 만료 시각 `et`를 설정합니다. 발행 시각을 사용할 수 없으면 IPE 수신 시각을 사용합니다. |
| LIVELINESS | AUTOMATIC·MANUAL_BY_TOPIC 모두 실제 DDS 이벤트를 사용하고, 관찰 방향의 `livelinessChanged`와 `alive_count`·`not_alive_count`를 상태 CIN에 기록합니다. |

`policy.qos_strictness`는 관찰 QoS가 publisher와 호환되지 않을 때 `reject`로 연결을 거부하거나
`demote`로 호환 가능한 값으로 조정합니다. MANUAL_BY_TOPIC에는 publisher와 호환되는 유한
`liveliness_lease_duration_ms`가 필요합니다.

DDS와 oneM2M의 보관·전송 의미는 다릅니다. KEEP_ALL도 CSE에서는 설정된 개수로 제한되며,
데이터 flexContainer(FCNT)에는 샘플별 만료를 적용할 수 없습니다. 원격 HISTORY·depth를 발견할 수 없으면
설정 기본값을 유지하고 `historyDiscoveryUnavailable` 상태를 기록합니다.
명령은 CIN 만료 시각, LIFESPAN, `command.max_age_ms`를 검사한 뒤 ROS에 발행합니다.

## 소스 구조

```text
config.py          실행 설정
main.py            네이티브 / Docker 실행 진입점
Dockerfile         ROS 2 Humble 실행 이미지
pyproject.toml     패키지·의존성·개발 도구 설정
src/ipe/
├── adapter/       ROS 2 연동·메시지 변환·RMW 선택
├── qos/           정책별 판단·설정 검증·oneM2M 매핑
├── core/          공통 자료형·데이터 파이프라인·명령·트랜잭션
├── onem2m/        HTTP·MQTT 통신·CSE 리소스 관리
└── runtime/       자동 발견·연결 계획·송수신·복구·상태 저장
```

## 개발 검사

```bash
python3 -m pip install -e ".[dev]"
ruff check --no-cache main.py src config.py
mypy main.py src
```

실제 DDS 연결, QoS 이벤트와 CSE 저장·만료 동작은 로봇과 CSE를 실행한 환경에서 확인합니다.

## 라이선스

이 프로젝트는 [BSD 3-Clause License](LICENSE)로 배포됩니다.
