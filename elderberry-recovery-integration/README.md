# Elderberry Recovery Integration

## 1. 프로젝트 소개

AWS와 On-premises 환경 간 장애 대응 및
복구 절차를 통합하는 하이브리드 클라우드
자동 복구 시스템이다.

진단 엔진의 장애 이벤트를 기반으로 복구 조건을
검증하고 펜싱 확인, 데이터베이스 승격,
DNS 전환 및 외부 서비스 검증을 수행하도록 설계하였다.

## 2. 주요 기능

- 진단 이벤트 수신 및 복구 정책 평가
- 장애 상태 및 복구 이력 관리
- 수동 펜싱 확인 및 안전 조건 검증
- AWS 펜싱 증거 수집
- CloudNativePG 데이터베이스 승격
- PostgreSQL 식별 및 쓰기 검증
- Cloudflare DNS 전환
- 외부 서비스 정상 응답 검증
- 관리자 승인 기반 복구 재시도
- React 기반 관제 대시보드

## 3. 기술 스택

| 구분 | 기술 |
| --- | --- |
| OS | Rocky Linux 8.10 |
| Language | Python 3.11, TypeScript |
| Backend | FastAPI, Uvicorn |
| Frontend | React, Vite |
| Infrastructure | AWS, Kubernetes |
| Database Operator | CloudNativePG |
| Database | PostgreSQL, SQLite |
| Monitoring 연동 | Prometheus |
| DNS | Cloudflare |
| Notification | Discord |
| Test | pytest |

## 4. 통합 복구 절차

1. 진단 엔진 장애 이벤트 수신
2. 장애 등록 및 복구 정책 평가
3. 수동 펜싱 확인
4. 펜싱 증거 및 안전 조건 검증
5. 대기 데이터베이스 및 복제 상태 확인
6. CloudNativePG 데이터베이스 승격
7. PostgreSQL 식별 및 쓰기 검증
8. Cloudflare DNS 전환
9. 외부 서비스 정상 응답 검증
10. 복구 결과 기록 및 알림

필수 안전 조건을 충족하지 못하면 복구를 보류한다.
관리자 승인 이후에도 안전 조건을 다시 검증한다.

## 5. 프로젝트 구조

    elderberry-recovery-integration/
    ├── app/
    │   ├── api/          # API 엔드포인트
    │   ├── core/         # 설정 및 인증
    │   ├── db/           # 장애 및 복구 이력 저장
    │   ├── models/       # 데이터 및 검증 모델
    │   └── services/     # 복구 절차 및 안전 로직
    ├── control-center/
    │   └── frontend/     # React 관제 대시보드
    ├── tests/            # 회귀 및 안전성 테스트
    ├── tools/            # 복구 워커 및 운영 도구
    ├── .env.example
    ├── requirements-release-lock.txt
    ├── RELEASE-NOTES.md
    ├── TREE.txt
    └── README.md

전체 디렉터리 구조는 TREE.txt를 참고한다.

## 6. Backend 실행 환경 구성

Python 3.11 기반의 독립적인 가상환경을 사용한다.

    python3.11 -m venv .venv
    source .venv/bin/activate
    python -m pip install -r requirements-release-lock.txt

위 명령어는 의존성 구성 예시이며,
실제 운영 환경 설정 및 복구 실행은 별도 검토가 필요하다.

## 7. Frontend 실행 환경 구성

    cd control-center/frontend
    npm ci
    npm run dev

프로덕션 빌드 및 정적 코드 검사:

    npm run build
    npm run lint

Frontend 의존성은 package-lock.json으로 관리한다.

## 8. 환경 설정

환경변수 이름은 .env.example을 참고한다.

실제 인증 정보와 운영 설정은 별도로 구성한다.

- AWS 접근 권한 및 인프라 설정
- Kubernetes 및 CloudNativePG 접근 권한
- PostgreSQL 접속 및 검증 설정
- Prometheus 연동 설정
- Cloudflare DNS 연동 설정
- 진단 엔진 API 연동 설정
- Discord 알림 설정
- 운영 데이터베이스 저장 경로

반출용 소스의 인프라 식별자는 예시 값으로
대체되어 있으므로 별도의 연동 검토가 필요하다.

## 9. 복구 안전 정책

- 확인되지 않은 인프라 상태를 정상으로 처리하지 않음
- 펜싱 검증 없이 데이터베이스 승격 금지
- 복제 상태 및 데이터 정합성 검증
- 중복 복구 실행 방지
- 복구 조건 미충족 시 HOLD 처리
- 관리자 승인 및 안전 조건 재검증
- 장애 처리 및 복구 이력 관리

## 10. 최종 검증 결과

| 검증 항목 | 결과 |
| --- | --- |
| Backend 회귀 테스트 | 6,242 / 6,242 PASS |
| Frontend Build | PASS |
| Frontend Lint 오류 | 0건 |
| Frontend 기존 Lint 경고 | 2건 |
| 최종 소스 무결성 | PASS |

Backend 테스트 실행 예시:

    python -m pytest tests/ -q

테스트 결과는 문서 변경 이전의 격리 검증 환경을
기준으로 하며, 실제 운영 복구 성공을 보장하지 않는다.

## 11. 보안 및 배포 유의사항

본 저장소는 민감한 운영 설정을 정리한
소스 공유용 버전이며 운영 배포 패키지가 아니다.

- 승인되지 않은 실제 복구 도구 실행 금지
- 실제 인증 정보 및 운영 데이터 별도 관리
- 실제 인프라 연동 및 전체 복구 검증 필요
- 브라우저 수준 검증 추가 필요
- 의존성 보안 취약점 검사 추가 필요
- 일부 테스트 식별자 출처 확인 필요

후속 진단 이벤트는 기존 복구 상태를 유지한다.
변경된 회귀 테스트 계약에 대해서는
담당자의 추가 검토가 필요하다.

환경변수 설정만으로 모든 실제 인프라 연동이
복원되는 것은 아니다.

세부 반출 사항은 RELEASE-NOTES.md를 참고한다.
