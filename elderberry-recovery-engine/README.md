# Elderberry Recovery Engine

장애 발생 시 진단 엔진으로부터 장애 정보를 전달받고,
인프라 상태와 복구 조건을 확인하여 복구 절차를 관리하는 시스템이다.

복구 조건이 충족되지 않거나 인프라 상태를 확인할 수 없는 경우
복구를 보류하며, 장애 처리 이력과 복구 결과를 관리한다.

## 1. 기술 스택

| 구분 | 기술 |
| --- | --- |
| OS | Rocky Linux 8.10 |
| Language | Python 3.11 |
| Backend | FastAPI |
| Frontend | React, TypeScript, Vite |
| ASGI Server | Uvicorn |
| Database | SQLite |
| Infrastructure | K3s, CloudNativePG, PostgreSQL |
| Monitoring 연동 | Prometheus |
| Notification | Discord Webhook |
| Test | pytest |

## 2. 장애 시나리오

### SITE_OUTAGE

운영 사이트에 장애가 발생한 경우다.

대기 사이트의 노드 상태, 데이터베이스 상태,
복제 상태 및 복제 지연 시간을 확인하고 복구 가능 여부를 판단한다.

### RECOVERY_UNAVAILABLE

복구에 필요한 인프라 또는 복구 조건이 충족되지 않은 경우다.

자동 복구를 제한하고 장애 상태와 판단 결과를 기록한다.
이후 인프라 상태를 재확인하여 복구 가능 여부를 다시 판단할 수 있다.

배포 장애는 현재 프로젝트 범위에 포함하지 않는다.

## 3. 주요 기능

- 진단 엔진의 장애 이벤트 수신 및 검증
- 장애 이벤트 및 처리 이력 관리
- 인프라 상태 조회
- 복구 가능 여부 판단
- 복구 실행 전 안전 조건 검증
- 장애 상태 전이 및 재평가
- 중복 복구 실행 방지
- 복구 결과 및 실패 이력 관리
- Discord 알림 및 전송 실패 재시도

## 4. 프로젝트 구조

    elderberry-recovery-engine/
    ├── app/                     # 백엔드 애플리케이션
    ├── tests/                   # 테스트 코드
    ├── control-center/frontend/ # 관제 대시보드
    ├── tools/                   # 복구 워커 및 운영 도구
    ├── TREE.txt                 # 전체 디렉터리 구조
    ├── requirements-release-lock.txt # 반출 기준 의존성
    ├── requirements.txt         # 실행 환경 의존성
    ├── requirements-dev.txt     # 개발 및 테스트 의존성
    ├── requirements-lock.txt    # 기존 개발 환경 패키지 목록
    ├── .gitignore
    └── README.md

가상환경, 환경변수 파일 및 데이터베이스는
각 실행 환경에서 별도로 구성한다.

## 5. 실행 환경 구성

Python 3.11을 사용하며, 진단 엔진과는 별도의 가상환경으로 관리한다.

가상환경 생성

    python3.11 -m venv .venv

가상환경 활성화

    source .venv/bin/activate

의존성 설치

    python -m pip install -r requirements-release-lock.txt

## 6. 서버 실행

환경변수 및 데이터베이스 설정을 완료한 후 실행한다.

    python -m uvicorn app.main:app --host 127.0.0.1 --port 8000

개발 환경에서는 로컬 인터페이스를 사용한다.
외부 접근이 필요한 경우 별도의 네트워크 및 접근 제어 설정을 적용한다.

## 7. API

### 서비스 상태 확인

    GET /health

### 인프라 상태 조회

    GET /api/v1/infrastructure/status

조회 항목

- 대기 사이트 K3s 노드 상태
- CloudNativePG 클러스터 상태
- 데이터베이스 복제 상태 지표
- 복제 지연 시간
- 전체 인프라 상태

인프라 상태는 다음 세 가지로 구분한다.

| 상태 | 설명 |
| --- | --- |
| READY | 조회 기준을 충족한 상태 |
| NOT_READY | 조회 기준을 충족하지 못한 상태 |
| UNKNOWN | 상태를 확인할 수 없는 경우 |

인프라 상태 조회 API는 복구 작업을 직접 실행하지 않는다.

READY 상태만으로 실제 복구 실행을 허용하지 않으며,
별도의 복구 안전 조건을 확인해야 한다.

collected_at은 API 응답 생성 시각이며,
개별 인프라 지표의 실제 측정 시각과 다를 수 있다.

## 8. 환경 설정

애플리케이션은 프로세스 환경변수를 통해 설정값을 전달받는다.
.env 파일은 자동으로 로드되지 않는다.

인프라 연동 전 다음 항목을 확인한다.

- Kubernetes 조회 전용 계정 및 접근 권한
- CloudNativePG 클러스터 조회 권한
- Prometheus 접근 경로
- 실제 복제 상태 및 복제 지연 지표
- 진단 엔진과의 API 연동 설정
- 데이터베이스 저장 경로
- Discord 알림 설정

인증 정보와 환경변수 파일은 소스 코드와 분리하여 관리한다.

실제 인프라 연동 및 복구 실행 설정은 검증이 완료된 후 적용한다.

## 9. 테스트

프로젝트 루트 디렉터리에서 실행한다.

    python -m pytest tests/ -q

최종 격리 검증 환경에서 총 477개의 Backend 테스트를 통과했다.
Frontend Build 및 Lint 검증도 통과했으며,
Lint 오류는 0건, 기존 경고는 3건이다.
테스트용 데이터베이스는 운영용 데이터베이스와 분리한다.

기존 테스트 결과는 모의 환경을 기준으로 하며,
실제 인프라에서의 복구 성공을 보장하지 않는다.

## 10. 복구 안전 정책

- 인프라 상태 조회는 읽기 전용으로 수행한다.
- 확인할 수 없는 상태를 정상으로 처리하지 않는다.
- 복구 조건을 충족하지 못하면 복구를 제한한다.
- 인프라 상태 조회와 복구 실행은 분리한다.
- 중복 복구 실행을 방지한다.
- 복구 실행 전 별도의 안전 조건을 검증한다.
- 인증 정보 및 데이터베이스 파일은 소스 코드에 포함하지 않는다.

## 11. 개발 현황

- 자동 복구 엔진 백엔드 구현
- 장애 시나리오 2종에 대한 모의 환경 검증
- Backend 회귀 테스트 477 / 477 통과
- React 기반 관제 대시보드 구현
- Frontend Build 및 Lint 검증 완료
- 소스 정리 및 리팩토링 완료
- 반출 대상 소스 무결성 검증 완료

## 12. Frontend 실행 환경

관제 대시보드는 control-center/frontend 디렉터리에 위치한다.

개발 환경 구성 및 실행 예시:

    cd control-center/frontend
    npm ci
    npm run dev

프로덕션 빌드:

    npm run build

정적 코드 검사:

    npm run lint

실제 API 연동 및 접근 제어 설정은 별도로 구성한다.

## 13. 보안 및 배포 유의사항

본 소스는 민감한 운영 설정을 제거하거나
예시 값으로 대체한 소스 공유용 버전이다.

- 실제 인증 정보 및 운영 DB 별도 관리
- 실제 인프라 식별자 및 접근 권한 별도 구성
- 환경변수 이름은 .env.example 참고
- 실제 복구 실행 전 안전 조건 검증
- 실제 운영 복구 및 브라우저 검증 추가 필요
- 의존성 보안 취약점 검사 추가 필요
- 일부 테스트 식별자 출처 확인 필요
- 후속 진단 이벤트 처리 계약 담당자 검토 필요

환경변수 설정만으로 모든 인프라 연동이
복원되는 것은 아니다.

즉시 운영 배포가 가능한 패키지로 검증되지 않았다.

전체 디렉터리 구조는 TREE.txt,
세부 반출 사항은 RELEASE-NOTES.md를 참고한다.
