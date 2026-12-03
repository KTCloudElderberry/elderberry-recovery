# Elderberry Recovery

## 1. 프로젝트 소개

AWS와 On-premises 환경으로 구성된 하이브리드
클라우드의 장애 대응 및 자동 복구 시스템이다.

진단 엔진으로부터 장애 이벤트를 전달받고,
인프라 상태와 복구 안전 조건을 검증하여
서비스 복구 절차를 수행하도록 설계하였다.

복구 조건이 충족되지 않는 경우 복구를 보류하며,
관리자가 관제 대시보드를 통해 장애 상태와
복구 진행 상황을 확인할 수 있도록 구성하였다.

## 2. 개발 목적

- 장애 대응 절차 자동화
- 서비스 중단 시간 최소화
- 데이터 정합성 및 서비스 연속성 확보
- Split-Brain 발생 방지
- 복구 과정의 가시성 확보
- 장애 대응 및 복구 이력 관리

## 3. 주요 기능

| 기능 | 설명 |
| --- | --- |
| 장애 이벤트 수신 | 진단 엔진의 장애 정보 수신 및 검증 |
| 복구 정책 판단 | 인프라 상태와 복구 가능 여부 판단 |
| 펜싱 검증 | 기존 운영 환경의 차단 여부 확인 |
| DB 승격 | CloudNativePG 기반 대기 DB 승격 |
| 데이터 검증 | PostgreSQL 식별 및 쓰기 가능 여부 검증 |
| DNS 전환 | Cloudflare 기반 서비스 접근 경로 전환 |
| 서비스 검증 | 외부 서비스 정상 응답 확인 |
| 복구 보류 | 안전 조건 미충족 시 복구 실행 제한 |
| 복구 재시도 | 관리자 승인 및 안전 조건 재검증 |
| 장애 알림 | Discord 기반 장애 및 복구 결과 전달 |
| 관제 대시보드 | 장애 상태, 복구 진행 및 이력 조회 |

## 4. 장애 시나리오

### SITE_OUTAGE

운영 사이트 장애 발생 시 대기 사이트의
인프라 및 데이터베이스 상태를 확인하고
안전 조건에 따라 복구 절차를 수행한다.

### RECOVERY_UNAVAILABLE

복구에 필요한 인프라 또는 안전 조건이
충족되지 않는 경우 복구를 보류한다.

관리자는 장애 상태와 복구 실패 원인을
확인하고 필요한 조치 후 재평가할 수 있다.

배포 장애는 프로젝트 범위에서 제외하였다.

## 5. 복구 프로세스

1. 진단 엔진 장애 이벤트 수신
2. 장애 이벤트 검증 및 등록
3. 인프라 상태 및 복구 정책 판단
4. 수동 펜싱 확인 및 안전 조건 검증
5. 대기 DB 상태 및 복제 상태 확인
6. CloudNativePG 데이터베이스 승격
7. PostgreSQL 식별 및 쓰기 검증
8. Cloudflare DNS 전환
9. 외부 서비스 정상 응답 검증
10. 복구 결과 기록 및 Discord 알림

각 단계에서 필수 안전 조건을 충족하지 못하면
복구 실행을 제한하거나 보류한다.

## 6. 기술 스택

| 구분 | 기술 |
| --- | --- |
| OS | Rocky Linux 8.10 |
| Language | Python 3.11, TypeScript |
| Backend | FastAPI, Uvicorn |
| Frontend | React, Vite |
| Database | SQLite, PostgreSQL |
| Container Orchestration | AWS EKS, K3s |
| Database Operator | CloudNativePG |
| Monitoring 연동 | Prometheus |
| DNS | Cloudflare |
| Notification | Discord Webhook |
| Test | pytest |
| Version Control | Git, GitHub |

## 7. 프로젝트 구조

    elderberry-recovery/
    ├── README.md
    ├── elderberry-recovery-engine/
    │   ├── app/
    │   ├── control-center/frontend/
    │   ├── tests/
    │   ├── tools/
    │   └── README.md
    └── elderberry-recovery-integration/
        ├── app/
        ├── control-center/frontend/
        ├── tests/
        ├── tools/
        └── README.md

### Recovery Engine

장애 이벤트 처리, 인프라 상태 조회,
복구 정책 판단 및 복구 안전 로직을 포함한다.

[Recovery Engine 상세 문서](./elderberry-recovery-engine/README.md)

### Recovery Integration

AWS와 On-premises 환경 간 복구 절차를
통합하고 펜싱, DB 승격, DNS 전환,
외부 서비스 검증 및 관제 기능을 제공한다.

[Recovery Integration 상세 문서](./elderberry-recovery-integration/README.md)

## 8. 복구 안전 정책

- 인프라 상태를 확인할 수 없으면 복구 제한
- 펜싱 검증 없이 데이터베이스 승격 금지
- 복제 상태 및 데이터 정합성 확인
- 중복 복구 실행 방지
- 관리자 승인 기반 복구 재시도
- 복구 단계별 결과 및 이력 관리
- 인증 정보와 운영 데이터의 분리 관리

## 9. 최종 검증 결과

| 검증 항목 | 결과 |
| --- | --- |
| Engine Backend 테스트 | 477 / 477 PASS |
| Integration Backend 테스트 | 6,242 / 6,242 PASS |
| 전체 Backend 테스트 | 6,719 / 6,719 PASS |
| Frontend Build | 2 / 2 PASS |
| Frontend Lint 오류 | 0건 |
| Frontend 기존 Lint 경고 | 5건 |
| 소스 파일 무결성 | PASS |

테스트 결과는 격리된 검증 환경을 기준으로 한다.
실제 운영 환경의 복구 성공을 보장하지 않는다.

## 10. 보안 및 배포 유의사항

본 저장소는 민감한 운영 설정을 제거하거나
예시 값으로 대체한 소스 공유용 저장소이다.

- 실제 인증 정보 및 운영 DB 별도 관리
- 인프라 식별자 및 접근 권한 별도 구성
- 실제 복구 실행 전 안전 조건 검증
- 운영 환경 연동 및 브라우저 검증 필요
- 의존성 보안 취약점 검사 추가 필요
- 일부 테스트 식별자의 출처 확인 필요
- 후속 진단 이벤트 처리 계약 담당자 검토 필요

환경변수 설정만으로 모든 실제 인프라 연동이
복원되는 것은 아니므로 별도 검토가 필요하다.

본 소스는 즉시 운영 배포가 가능한
패키지로 검증된 상태가 아니다.

세부 사항은 각 프로젝트의 README.md 및
RELEASE-NOTES.md를 참고한다.
