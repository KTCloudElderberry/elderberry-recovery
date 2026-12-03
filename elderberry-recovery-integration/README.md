# Elderberry Recovery Integration

## Project Overview

Hybrid-cloud disaster recovery integration system
for coordinated AWS and on-premises recovery.

## Core Features

- Diagnosis event ingestion and recovery policy evaluation
- Incident lifecycle and recovery history management
- Manual fencing confirmation and safety verification
- AWS fencing evidence collection
- CloudNativePG promotion workflow
- PostgreSQL identity and write verification
- Cloudflare DNS switching
- External service verification
- Approval-based recovery retry
- React control-center dashboard

## Technology Stack

- Backend: Python, FastAPI
- Frontend: React, TypeScript, Vite
- Infrastructure: AWS, Kubernetes, CloudNativePG
- Database: PostgreSQL, SQLite
- Monitoring integration: Prometheus
- DNS integration: Cloudflare
- Notifications: Discord

## Project Structure

- app/api: API endpoints
- app/core: Configuration and authentication
- app/db: Incident and recovery persistence
- app/models: Data and validation models
- app/services: Recovery orchestration and safety logic
- control-center/frontend: React dashboard
- tools: Recovery workers and operational utilities
- tests: Automated regression and safety tests

See TREE.txt for the directory structure.

## Dependencies

Python dependencies are recorded in
requirements-release-lock.txt.

Frontend dependencies are recorded in
control-center/frontend/package-lock.json.

## Configuration

See .env.example for environment variable names.

Real credentials and operational configuration
must be provisioned separately.

Infrastructure identifiers in this release have
been sanitized. Environment configuration alone
may not restore every live infrastructure binding.

## Validation

- Backend regression: 6242/6242 passed
- Frontend production build: passed
- Frontend lint: passed with 2 existing warnings
- Final source integrity: verified

These results were obtained in isolated validation
environments before documentation-only changes.

## Safety and Release Limitations

This is a sanitized source-sharing candidate,
not a production deployment package.

Do not execute operational recovery tools without
authorized infrastructure configuration and review.

Full live recovery and browser-level verification
have not been completed for this release.

Dependency vulnerability assessment and remaining
test identity provenance review are pending.

Follow-up diagnosis records preserve recovery state.
The changed regression contract requires owner review.

See RELEASE-NOTES.md for additional release details.
