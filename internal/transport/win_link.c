/*
 * Windows link shim for moonbitlang/async 0.22.5.
 *
 * `async/internal/fd_util/stub.c` calls `closesocket` on Windows but its
 * translation unit does not carry `#pragma comment(lib, "ws2_32.lib")`.
 * Production executables pull in the event-loop stubs, which do carry the
 * pragma; a test binary (e.g. this package's whitebox test) that references
 * `close_fd` without the event loop fails to link with LNK2019 on
 * `__imp_closesocket`. `Core::new` references this no-op so the object is
 * always present, and the pragma below adds the socket library on Windows.
 * It is an empty function on every other platform.
 */

#include <moonbit.h>

#ifdef _WIN32
#pragma comment(lib, "ws2_32.lib")
#endif

MOONBIT_FFI_EXPORT
void moon_nacos_ensure_winsock_link(void) {}
