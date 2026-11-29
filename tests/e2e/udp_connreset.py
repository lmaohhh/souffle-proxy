"""Windows SIO_UDP_CONNRESET suppression for Python-side UDP/QUIC sockets.

On Windows, a UDP socket that sends to a port that has gone dead receives an
ICMP port-unreachable, surfaced as WSAECONNRESET (10054) on the next recv.
asyncio's ProactorEventLoop datagram transport treats ConnectionResetError as
fatal (``_force_close``): the transport silently dies — the socket stays
visible in netstat but every further datagram is dropped. That is how the H3
mock died mid-suite: a proxy process was killed without a QUIC CONNECTION_CLOSE,
the mock's packet to the dead address raised WSAECONNRESET, the mock's UDP
transport force-closed, and every subsequent QUIC client (fresh handshake)
timed out — while TCP/H2 kept working, making it look like a proxy-side bug.

souffle_proxy clears SIO_UDP_CONNRESET (0x9800000C) on its own QUIC sockets
(upstream.rs ``configure_windows_udp_socket``); this helper applies the same
suppression to the mock's aioquic server socket so it survives ICMP resets the
same way.
"""

import ctypes
import sys

SIO_UDP_CONNRESET = 0x9800000C


def suppress_udp_connreset(transport_or_socket) -> bool:
    """Clear SIO_UDP_CONNRESET on a Windows UDP socket. Accepts a raw socket
    or an asyncio transport (uses get_extra_info('socket')). Returns True when
    the ioctl was issued; False otherwise (non-Windows / no socket / failure).
    Never raises — callers may call it unconditionally."""
    if sys.platform != "win32":
        return False
    try:
        sock = transport_or_socket
        if hasattr(sock, "get_extra_info"):
            sock = sock.get_extra_info("socket")
        if sock is None:
            return False
        disable = ctypes.c_uint32(0)  # FALSE = stop reporting WSAECONNRESET
        returned = ctypes.c_uint32(0)
        ret = ctypes.windll.ws2_32.WSAIoctl(
            int(sock.fileno()),
            SIO_UDP_CONNRESET,
            ctypes.byref(disable),
            ctypes.sizeof(disable),
            None,
            0,
            ctypes.byref(returned),
            None,
            None,
        )
        return ret == 0
    except Exception:
        return False
