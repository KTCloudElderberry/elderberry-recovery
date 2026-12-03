# elderberry-recovery-integration

## Release status

Elderberry disaster recovery engine.

## Source structure

- app/: Backend recovery services and API
- control-center/frontend/: React dashboard
- tools/: Recovery worker and CLI
- tests/: Automated verification

## Configuration

See .env.example for the configuration inventory.

Do not commit actual credentials, operational databases,
private infrastructure settings or runtime evidence.

Automatic recovery, execution and administrative
mutations must remain disabled until deployment validation.

## Dependencies

requirements-release-lock.txt records the deduplicated
isolated test environment package versions.

A fresh dependency installation has not been verified.

## Verification limitations

Previous isolated regression tests passed:
Engine: 477
Integration: 6242

These results precede release configuration changes.

Live end-to-end infrastructure recovery has not
been fully verified.

Final release security review and regression tests
remain pending.

Large recovery worker functions were preserved
to avoid changing safety and execution contracts.
