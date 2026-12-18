"""Windows overlapped byte pipes. No filesystem, socket or database operations.

Endpoints are single-thread-owned. poll performs bounded nonblocking work;
close cancels and drains outstanding operations before releasing their buffers.
"""
import ctypes
import math
import os
import threading
from collections import deque
from ctypes import wintypes as W

from .wire import Framer, MAX_FRAME_BYTES, encode_frame


class PipeDisconnected(OSError):
    pass


class QueueFull(BufferError):
    pass


class OVERLAPPED(ctypes.Structure):
    _fields_ = [("Internal", ctypes.c_size_t), ("InternalHigh", ctypes.c_size_t),
                ("Offset", W.DWORD), ("OffsetHigh", W.DWORD), ("hEvent", W.HANDLE)]


class SECURITY_ATTRIBUTES(ctypes.Structure):
    _fields_ = [("nLength", W.DWORD), ("lpSecurityDescriptor", W.LPVOID),
                ("bInheritHandle", W.BOOL)]


if os.name == "nt":
    _k = ctypes.WinDLL("kernel32", use_last_error=True)
    _a = ctypes.WinDLL("advapi32", use_last_error=True)

    def _bind(dll, name, result, args):
        fn = getattr(dll, name)
        fn.restype, fn.argtypes = result, args
        return fn

    _WAIT_OBJECT_0 = 0x00000000
    _WAIT_TIMEOUT = 0x00000102
    _WAIT_FAILED = 0xFFFFFFFF
    _MAXIMUM_WAIT_OBJECTS = 64
    _MAX_WAIT_TIMEOUT_MS = 0xFFFFFFFE

    _create = _bind(_k, "CreateNamedPipeW", W.HANDLE,
                    [W.LPCWSTR, W.DWORD, W.DWORD, W.DWORD, W.DWORD, W.DWORD,
                     W.DWORD, ctypes.POINTER(SECURITY_ATTRIBUTES)])
    _open = _bind(_k, "CreateFileW", W.HANDLE,
                  [W.LPCWSTR, W.DWORD, W.DWORD, W.LPVOID, W.DWORD, W.DWORD, W.HANDLE])
    _event = _bind(_k, "CreateEventW", W.HANDLE, [W.LPVOID, W.BOOL, W.BOOL, W.LPCWSTR])
    _mutex = _bind(_k, "CreateMutexW", W.HANDLE,
                   [ctypes.POINTER(SECURITY_ATTRIBUTES), W.BOOL, W.LPCWSTR])
    _close = _bind(_k, "CloseHandle", W.BOOL, [W.HANDLE])
    _reset = _bind(_k, "ResetEvent", W.BOOL, [W.HANDLE])
    _set_event = _bind(_k, "SetEvent", W.BOOL, [W.HANDLE])
    _wait_multi = _bind(_k, "WaitForMultipleObjects", W.DWORD,
                        [W.DWORD, ctypes.POINTER(W.HANDLE), W.BOOL, W.DWORD])
    _connect = _bind(_k, "ConnectNamedPipe", W.BOOL, [W.HANDLE, ctypes.POINTER(OVERLAPPED)])
    _read = _bind(_k, "ReadFile", W.BOOL,
                  [W.HANDLE, W.LPVOID, W.DWORD, ctypes.POINTER(W.DWORD), ctypes.POINTER(OVERLAPPED)])
    _write = _bind(_k, "WriteFile", W.BOOL,
                   [W.HANDLE, W.LPVOID, W.DWORD, ctypes.POINTER(W.DWORD), ctypes.POINTER(OVERLAPPED)])
    _result = _bind(_k, "GetOverlappedResult", W.BOOL,
                    [W.HANDLE, ctypes.POINTER(OVERLAPPED), ctypes.POINTER(W.DWORD), W.BOOL])
    _cancel = _bind(_k, "CancelIoEx", W.BOOL, [W.HANDLE, ctypes.POINTER(OVERLAPPED)])
    _process = _bind(_k, "GetCurrentProcess", W.HANDLE, [])
    _token = _bind(_a, "OpenProcessToken", W.BOOL, [W.HANDLE, W.DWORD, ctypes.POINTER(W.HANDLE)])
    _token_info = _bind(_a, "GetTokenInformation", W.BOOL,
                        [W.HANDLE, ctypes.c_int, W.LPVOID, W.DWORD, ctypes.POINTER(W.DWORD)])
    _sid_string = _bind(_a, "ConvertSidToStringSidW", W.BOOL,
                        [W.LPVOID, ctypes.POINTER(W.LPWSTR)])
    _descriptor = _bind(_a, "ConvertStringSecurityDescriptorToSecurityDescriptorW", W.BOOL,
                        [W.LPCWSTR, W.DWORD, ctypes.POINTER(W.LPVOID), ctypes.POINTER(W.DWORD)])
    _free = _bind(_k, "LocalFree", W.LPVOID, [W.LPVOID])


def _error():
    return ctypes.WinError(ctypes.get_last_error())


def _security():
    """Explicit protected DACL granting only the process user's SID access."""
    token = W.HANDLE()
    sid = W.LPWSTR()
    if not _token(_process(), 8, ctypes.byref(token)):
        raise _error()
    try:
        size = W.DWORD()
        _token_info(token, 1, None, 0, ctypes.byref(size))
        info = ctypes.create_string_buffer(size.value)
        if not _token_info(token, 1, info, size, ctypes.byref(size)):
            raise _error()
        sid_ptr = ctypes.cast(info, ctypes.POINTER(W.LPVOID))[0]
        if not _sid_string(sid_ptr, ctypes.byref(sid)):
            raise _error()
        descriptor = W.LPVOID()
        if not _descriptor("D:P(A;;GA;;;" + sid.value + ")", 1,
                           ctypes.byref(descriptor), None):
            raise _error()
        return SECURITY_ATTRIBUTES(ctypes.sizeof(SECURITY_ATTRIBUTES), descriptor, False)
    finally:
        if sid:
            _free(ctypes.cast(sid, W.LPVOID))
        _close(token)


def wait_handles(handles, timeout_ms):
    """Wait until any Windows handle in handles is signaled or timeout_ms elapses.

    Returns the 0-based index of the signaled handle, or None on timeout.
    Rejects non-finite/bool timeouts and clamps finite values to [0, 0xFFFFFFFE]
    so callers can never accidentally pass INFINITE (0xFFFFFFFF) or wrap DWORD.
    """
    if os.name != "nt":
        raise OSError("wait_handles requires Windows")
    if isinstance(timeout_ms, bool) or not isinstance(timeout_ms, (int, float)):
        raise ValueError("timeout_ms must be a finite number")
    if isinstance(timeout_ms, float) and not math.isfinite(timeout_ms):
        raise ValueError("timeout_ms must be a finite number")
    if not handles:
        return None
    if len(handles) > _MAXIMUM_WAIT_OBJECTS:
        raise ValueError("too many wait handles")
    if timeout_ms < 0:
        timeout = 0
    elif timeout_ms > _MAX_WAIT_TIMEOUT_MS:
        timeout = _MAX_WAIT_TIMEOUT_MS
    else:
        timeout = int(timeout_ms)
    array_type = W.HANDLE * len(handles)
    array = array_type(*handles)
    result = _wait_multi(len(handles), array, False, timeout)
    if result == _WAIT_TIMEOUT:
        return None
    if result == _WAIT_FAILED:
        raise _error()
    if _WAIT_OBJECT_0 <= result < _WAIT_OBJECT_0 + len(handles):
        return int(result - _WAIT_OBJECT_0)
    return None


class PipeWakeEvent(object):
    """Thread-safe Windows manual-reset event for waking WaitForMultipleObjects."""

    def __init__(self):
        if os.name != "nt":
            raise OSError("Windows wake events require Windows")
        handle = _event(None, True, False, None)
        if not handle:
            raise _error()
        self._handle = handle
        self._lock = threading.Lock()
        self._closed = False

    @property
    def handle(self):
        return self._handle

    def set(self):
        with self._lock:
            if self._closed or not self._handle:
                return False
            if not _set_event(self._handle):
                raise _error()
            return True

    def reset(self):
        with self._lock:
            if self._closed or not self._handle:
                return False
            if not _reset(self._handle):
                raise _error()
            return True

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            handle = self._handle
            self._handle = None
            if handle:
                _close(handle)


def normalize_pipe_key(name):
    """Strip optional \\\\.\\pipe\\ prefix case-insensitively and return lowercase simple name."""
    if not isinstance(name, str):
        raise ValueError("pipe name must be a local simple name")
    prefix = "\\\\.\\pipe\\"
    if name[:len(prefix)].lower() == prefix:
        name = name[len(prefix):]
    if not name or any(c in name for c in "\\/\x00"):
        raise ValueError("pipe name must be a local simple name")
    return name.lower()


class LocalNamedMutex(object):
    """Single-owner local Windows named mutex guarding a pipe name across strategies."""

    def __init__(self, pipe_name):
        if os.name != "nt":
            raise OSError("named mutexes require Windows")
        key = normalize_pipe_key(pipe_name)
        self.pipe_name = pipe_name
        self.key = key
        self.name = "Local\\qmt-bridge.pipe." + key
        self._handle = None
        self._closed = False
        sa = _security()
        try:
            handle = _mutex(ctypes.byref(sa), False, self.name)
            last_error = ctypes.get_last_error()
        finally:
            _free(sa.lpSecurityDescriptor)
        if not handle:
            raise ctypes.WinError(last_error)
        if last_error == 183:  # ERROR_ALREADY_EXISTS
            _close(handle)
            raise RuntimeError("CONFLICTING_IPC_STRATEGY_RUNNING: " + str(pipe_name))
        self._handle = handle

    def close(self):
        if self._closed:
            return
        self._closed = True
        handle = self._handle
        self._handle = None
        if handle:
            _close(handle)


class _Operation:
    def __init__(self):
        self.ov = OVERLAPPED()
        self.ov.hEvent = _event(None, True, False, None)
        if not self.ov.hEvent:
            raise _error()
        self.pending = False
        self.buffer = None


class PipeEndpoint:
    def __init__(self, name, server=False, max_frame_bytes=MAX_FRAME_BYTES,
                 max_queue_bytes=128 * 1024 * 1024):
        if os.name != "nt":
            raise OSError("named pipes require Windows")
        if not isinstance(name, str):
            raise ValueError("pipe name must be a local simple name")
        prefix = "\\\\.\\pipe\\"
        if name[:len(prefix)].lower() == prefix:
            name = name[len(prefix):]
        if not name or any(c in name for c in "\\/\x00"):
            raise ValueError("pipe name must be a local simple name")
        self.name = prefix + name
        self.server = server
        self.connected = False
        self.closed = False
        self.last_connect_error = 0
        self.handle = None
        self.framer = Framer(max_frame_bytes)
        self.max_frame_bytes = max_frame_bytes
        self.max_queue_bytes = max_queue_bytes
        self.queue = deque()
        self.queued_bytes = 0
        self.offset = 0
        self._write_lock = None
        self._stop_check = None
        self.ops = []
        try:
            for _ in range(3):
                self.ops.append(_Operation())
            self.connect_op, self.read_op, self.write_op = self.ops
            if server:
                sa = _security()
                try:
                    # duplex | overlapped | first instance; byte mode | reject remote.
                    handle = _create(self.name, 3 | 0x40000000 | 0x00080000,
                                     8, 1, 65536, 65536, 0, ctypes.byref(sa))
                finally:
                    _free(sa.lpSecurityDescriptor)
                if handle == ctypes.c_void_p(-1).value:
                    raise _error()
                self.handle = handle
        except Exception:
            self.close()
            raise

    def send(self, message):
        if self.closed:
            raise PipeDisconnected("endpoint is closed")
        frame = encode_frame(message, self.max_frame_bytes)
        if self.queued_bytes + len(frame) > self.max_queue_bytes:
            raise QueueFull("outbound pipe queue is full")
        self.queue.append(frame)
        self.queued_bytes += len(frame)

    def _complete(self, op):
        count = W.DWORD()
        if not _result(self.handle, ctypes.byref(op.ov), ctypes.byref(count), False):
            error = ctypes.get_last_error()
            if error == 996:  # ERROR_IO_INCOMPLETE
                return None
            raise PipeDisconnected(error, "pipe operation failed")
        op.pending = False
        return count.value

    def _connection(self):
        if self.connected:
            return True
        if not self.server:
            handle = _open(self.name, 0xC0000000, 0, None, 3, 0x40000000, None)
            if handle == ctypes.c_void_p(-1).value:
                error = ctypes.get_last_error()
                self.last_connect_error = error
                if error in (2, 231):  # absent or busy: retry next poll
                    return False
                raise OSError(error, "cannot connect to local pipe")
            self.last_connect_error = 0
            self.handle = handle
            self.connected = True
            return True
        op = self.connect_op
        if op.pending:
            if self._complete(op) is None:
                return False
        elif not _connect(self.handle, ctypes.byref(op.ov)):
            error = ctypes.get_last_error()
            if error == 997:
                op.pending = True
                return False
            if error != 535:  # ERROR_PIPE_CONNECTED: client won the race
                raise PipeDisconnected(error, "pipe connect failed")
        self.connected = True
        return True

    def set_write_gate(self, lock, stop_check):
        """Serialize first native WriteFile submission against external stop."""
        self._write_lock = lock
        self._stop_check = stop_check

    def _io(self, op, writing):
        if op.pending:
            count = self._complete(op)
            if count is None:
                return None
        else:
            if writing and not self.queue:
                return None
            _reset(op.ov.hEvent)
            if writing:
                data = self.queue[0][self.offset:self.offset + 65536]
                op.buffer = ctypes.create_string_buffer(data, len(data))
            else:
                op.buffer = ctypes.create_string_buffer(65536)
            count_out = W.DWORD()
            if writing and self._write_lock is not None:
                aborted = False
                with self._write_lock:
                    if self._stop_check is not None and self._stop_check():
                        aborted = True
                    else:
                        ok = _write(self.handle, op.buffer, len(op.buffer),
                                    ctypes.byref(count_out), ctypes.byref(op.ov))
                        error = 0 if ok else ctypes.get_last_error()
                if aborted:
                    op.buffer = None
                    return None
            else:
                fn = _write if writing else _read
                ok = fn(self.handle, op.buffer, len(op.buffer),
                        ctypes.byref(count_out), ctypes.byref(op.ov))
                error = 0 if ok else ctypes.get_last_error()
            if not ok:
                if error == 997:
                    op.pending = True
                    return None
                raise PipeDisconnected(error, "pipe I/O failed")
            count = count_out.value
        if not count:
            raise PipeDisconnected("pipe peer disconnected")
        if writing:
            self.offset += count
            if self.offset == len(self.queue[0]):
                self.queued_bytes -= len(self.queue.popleft())
                self.offset = 0
            op.buffer = None
            return []
        data = op.buffer.raw[:count]
        op.buffer = None
        return self.framer.feed(data)

    def flush_writes(self, max_steps=16):
        """Advance outbound writes nonblockingly without reading inbound frames.

        Normal I/O only uses GetOverlappedResult(..., False). On pipe error,
        close() cancels pending overlapped I/O and drains completion so kernel-
        owned OVERLAPPED/buffer memory is never released prematurely.
        """
        if self.closed:
            raise PipeDisconnected("endpoint is closed")
        if not self.connected or (not self.queue and not self.write_op.pending):
            return False
        progressed = False
        try:
            for _ in range(max_steps):
                if not self.queue and not self.write_op.pending:
                    break
                if self._io(self.write_op, True) is None:
                    break
                progressed = True
            return progressed
        except Exception:
            self.close()
            raise

    def pending_wait_handles(self):
        """Return only OVERLAPPED event handles for operations currently pending."""
        if self.closed:
            return []
        handles = []
        for op in self.ops:
            if op.pending and op.ov.hEvent:
                handles.append(op.ov.hEvent)
        return handles

    def needs_pump(self):
        """Return True when nonblocking I/O can advance immediately without waiting."""
        if self.closed:
            return False
        if self._stop_check is not None and self._stop_check():
            return False
        if not self.connected:
            return (not self.server) or (not self.connect_op.pending)
        return (not self.read_op.pending) or (bool(self.queue) and not self.write_op.pending)

    def poll(self):
        if self.closed:
            raise PipeDisconnected("endpoint is closed")
        messages = []
        try:
            if not self._connection():
                return []
            for _ in range(16):
                read = self._io(self.read_op, False)
                if read is not None:
                    messages.extend(read)
                written = self._io(self.write_op, True)
                if read is None and written is None:
                    break
            return messages
        except Exception:
            self.close()
            if messages:
                # Deliver already received frames; next poll reports the closure.
                return messages
            raise

    def close(self):
        """Close the pipe safely.

        Exception/shutdown contract: while normal poll()/flush_writes() paths
        never block, close() issues CancelIoEx and synchronously drains pending
        local-pipe operations via GetOverlappedResult(..., True) before freeing
        OVERLAPPED structures and buffers, preventing Windows kernel UAF.
        """
        if self.closed:
            return
        self.closed = True
        self.connected = False
        if self.handle is not None:
            for op in self.ops:
                if op.pending:
                    _cancel(self.handle, ctypes.byref(op.ov))
            for op in self.ops:
                if op.pending:
                    count = W.DWORD()
                    # Drain cancellation before releasing OVERLAPPED/buffer memory.
                    _result(self.handle, ctypes.byref(op.ov), ctypes.byref(count), True)
                    op.pending = False
            _close(self.handle)
            self.handle = None
        for op in self.ops:
            _close(op.ov.hEvent)
            op.buffer = None
        self.ops = []
        self.queue.clear()
        self.queued_bytes = 0
