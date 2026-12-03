"""Single-host recovery process exclusion.

All recovery workers must use the same trusted local
lock directory and lock filename.

This advisory lock does not authorize recovery execution,
release database locks, or establish infrastructure safety.

Do not fork while holding this lock.
Never delete or replace the lock file.
"""

from pathlib import Path
import errno
import fcntl
import os
import stat


class RecoveryProcessLockError(RuntimeError):
    """Process lock could not be safely established."""


class RecoveryProcessLockBusy(RecoveryProcessLockError):
    """Another cooperating process holds the lock."""


class RecoveryProcessLock:
    """Non-blocking exclusive recovery process lock."""

    LOCK_FILENAME = "recovery-execution.lock"

    def __init__(self, directory: Path):
        if not isinstance(directory, Path):
            raise TypeError("Lock directory must be a Path")

        if not directory.is_absolute():
            raise RecoveryProcessLockError(
                "Absolute lock directory is required"
            )

        self._directory = directory
        self._fd = None
        self._owner_pid = None

    @staticmethod
    def _validate_directory(info):
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):
            raise RecoveryProcessLockError(
                "Unsafe process lock directory"
            )

    @staticmethod
    def _validate_file(info):
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.geteuid()
            or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_size != 0
        ):
            raise RecoveryProcessLockError(
                "Unsafe process lock file"
            )

    def acquire(self):
        """Acquire exclusive ownership without waiting."""

        if self._fd is not None:
            raise RecoveryProcessLockError(
                "Process lock instance is already acquired"
            )

        directory = self._directory

        if directory.resolve(strict=True) != directory:
            raise RecoveryProcessLockError(
                "Lock directory path is not canonical"
            )

        directory_fd = os.open(
            directory,
            os.O_RDONLY
            | os.O_DIRECTORY
            | os.O_NOFOLLOW
            | os.O_CLOEXEC,
        )

        fd = None

        try:
            directory_info = os.fstat(directory_fd)

            self._validate_directory(directory_info)

            try:
                existing = os.stat(
                    self.LOCK_FILENAME,
                    dir_fd=directory_fd,
                    follow_symlinks=False,
                )
            except FileNotFoundError:
                existing = None

            if existing is not None:
                self._validate_file(existing)

            fd = os.open(
                self.LOCK_FILENAME,
                os.O_RDWR
                | os.O_CREAT
                | os.O_NOFOLLOW
                | os.O_CLOEXEC
                | os.O_NONBLOCK,
                0o600,
                dir_fd=directory_fd,
            )

            file_info = os.fstat(fd)

            self._validate_file(file_info)

            try:
                fcntl.flock(
                    fd,
                    fcntl.LOCK_EX | fcntl.LOCK_NB,
                )
            except OSError as exc:
                if exc.errno in {
                    errno.EACCES,
                    errno.EAGAIN,
                }:
                    raise RecoveryProcessLockBusy(
                        "Recovery process lock is busy"
                    ) from exc
                raise

            current_file = os.stat(
                self.LOCK_FILENAME,
                dir_fd=directory_fd,
                follow_symlinks=False,
            )

            self._validate_file(current_file)

            if (
                current_file.st_dev,
                current_file.st_ino,
            ) != (
                file_info.st_dev,
                file_info.st_ino,
            ):
                raise RecoveryProcessLockError(
                    "Process lock file identity changed"
                )

            current_directory = directory.lstat()

            self._validate_directory(current_directory)

            if (
                current_directory.st_dev,
                current_directory.st_ino,
            ) != (
                directory_info.st_dev,
                directory_info.st_ino,
            ):
                raise RecoveryProcessLockError(
                    "Process lock directory identity changed"
                )

            self._fd = fd
            self._owner_pid = os.getpid()

            fd = None

        finally:
            try:
                if fd is not None:
                    os.close(fd)
            finally:
                os.close(directory_fd)

    def assert_owned(self):
        """Reject use outside the acquiring process."""

        if (
            self._fd is None
            or self._owner_pid != os.getpid()
        ):
            raise RecoveryProcessLockError(
                "Current process does not own the lock"
            )

        opened = os.fstat(self._fd)

        self._validate_file(opened)

        current = (
            self._directory / self.LOCK_FILENAME
        ).lstat()

        self._validate_file(current)

        if (
            opened.st_dev,
            opened.st_ino,
        ) != (
            current.st_dev,
            current.st_ino,
        ):
            raise RecoveryProcessLockError(
                "Process lock file identity changed"
            )

    def release(self):
        """Close ownership without deleting the lock file."""

        if self._fd is None:
            return

        if self._owner_pid != os.getpid():
            raise RecoveryProcessLockError(
                "Only the acquiring process may release"
            )

        fd = self._fd

        self._fd = None
        self._owner_pid = None

        os.close(fd)

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.release()
        return False
