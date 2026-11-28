"""自包含的 RESP2 一次性连接助手（零第三方依赖，标准库实现）。

为什么需要它：
- 槽处于 IMPORTING 状态时，对导入节点的普通键命令会回 ASK 重定向，
  必须在**同一条连接**上先发 ASKING，再发真正的命令；
- ASKING 是连接级一次性标志，只对紧随的下一条命令有效；
- redis-py 的连接池/高层 Connection 在本环境实测会出现 ASKING 标志
  丢失或残留，导致 ASK 重定向或误判。
因此这里用裸 TCP 连接自行打包 RESP2、自行解析，每条 ASKING 会话
都用全新 socket，用完即关，行为完全确定。
"""
from __future__ import annotations

import socket

from .config import NodeAddr


class AskRedirect(Exception):
    """服务端回 ASK：通常意味着 ASKING 标志未生效，属编程错误。"""


class MovedRedirect(Exception):
    """服务端回 MOVED：键/槽不在该节点。"""


class ResponseErr(Exception):
    """-ERR 通用错误。"""


def _pack(*args) -> bytes:
    out = [b"*%d\r\n" % len(args)]
    for arg in args:
        if isinstance(arg, str):
            arg = arg.encode()
        elif isinstance(arg, bool):
            arg = b"1" if arg else b"0"
        elif isinstance(arg, int):
            arg = str(arg).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(arg), arg))
    return b"".join(out)


class _Reader:
    def __init__(self, sock: socket.socket, decode: bool) -> None:
        self._sock = sock
        self._buf = b""
        self._decode = decode

    def _fill(self) -> None:
        chunk = self._sock.recv(65536)
        if not chunk:
            raise ConnectionError("连接被对端关闭")
        self._buf += chunk

    def _read_line(self) -> bytes:
        while b"\r\n" not in self._buf:
            self._fill()
        line, self._buf = self._buf.split(b"\r\n", 1)
        return line

    def _read_exact(self, n: int) -> bytes:
        while len(self._buf) < n + 2:
            self._fill()
        data = self._buf[:n]
        self._buf = self._buf[n + 2:]  # 跳过结尾 \r\n
        return data

    def read_reply(self):
        line = self._read_line()
        prefix, payload = line[:1], line[1:]
        if prefix == b"+":
            return payload.decode() if self._decode else payload
        if prefix == b"-":
            text = payload.decode()
            if text.startswith("ASK "):
                raise AskRedirect(text)
            if text.startswith("MOVED "):
                raise MovedRedirect(text)
            raise ResponseErr(text)
        if prefix == b":":
            return int(payload)
        if prefix == b"$":
            n = int(payload)
            if n == -1:
                return None
            data = self._read_exact(n)
            return data.decode() if self._decode else data
        if prefix == b"*":
            n = int(payload)
            if n == -1:
                return None
            return [self.read_reply() for _ in range(n)]
        raise ProtocolError(f"未知 RESP 类型: {line!r}")


class ProtocolError(Exception):
    pass


def asking_session(node: NodeAddr, binary: bool = False):
    """打开全新连接并发送 ASKING，返回 (send_cmd, close)。

    binary=True 时 bulk string 保留 bytes，否则解码为 str。
    """
    sock = socket.create_connection((node.host, node.port), timeout=10)
    sock.settimeout(10)
    reader = _Reader(sock, decode=not binary)
    sock.sendall(_pack("ASKING"))
    reader.read_reply()  # ASKING -> OK

    def send_cmd(*args):
        sock.sendall(_pack(*args))
        return reader.read_reply()

    def close() -> None:
        try:
            sock.close()
        except Exception:  # noqa: BLE001
            pass

    return send_cmd, close


def asking_commands(node: NodeAddr, commands: list[tuple], binary: bool = False) -> list:
    """每条命令各开一条带 ASKING 的全新连接执行，用完即关。

    ASKING 是连接级一次性标志，只对紧随的下一条命令有效；为彻底避免
    连接状态串扰，这里不复用连接。ASK/MOVED 重定向由调用方语义化处理。
    """
    results = []
    for cmd in commands:
        send_cmd, close = asking_session(node, binary=binary)
        try:
            results.append(send_cmd(*cmd))
        finally:
            close()
    return results
