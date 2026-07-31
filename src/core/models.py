from dataclasses import dataclass
from pathlib import Path


# Proxy modes supported by create_telegram_client / UI
PROXY_TYPES = frozenset({"none", "mtproxy", "socks5", "http"})


@dataclass(frozen=True)
class Settings:
    api_id: int
    api_hash: str
    phone: str
    channel: str
    download_dir: Path
    session_name: str
    startup_scan_limit: int
    download_concurrency: int
    use_mtproxy: bool
    mtproxy_link: str
    use_sftp: bool
    sftp_host: str
    sftp_port: int
    sftp_username: str
    sftp_password: str
    sftp_remote_dir: str
    cleanup_local_after_sftp: bool
    use_ftps: bool
    ftps_host: str
    ftps_port: int
    ftps_username: str
    ftps_password: str
    ftps_remote_dir: str
    ftps_encoding: str
    ftps_verify_tls: bool
    ftps_passive_mode: bool
    ftps_security_mode: str
    ftps_upload_concurrency: int
    cleanup_local_after_ftps: bool
    ftps_verify_hash: bool = True
    # Network proxy (SOCKS5 / HTTP). MTProxy uses use_mtproxy + mtproxy_link.
    # proxy_type: none | mtproxy | socks5 | http
    proxy_type: str = "none"
    proxy_host: str = ""
    proxy_port: int = 0
    proxy_username: str = ""
    proxy_password: str = ""

    def effective_proxy_type(self) -> str:
        """Resolve proxy mode with backward-compatible use_mtproxy flag."""
        raw = (self.proxy_type or "none").strip().lower()
        if raw in PROXY_TYPES and raw != "none":
            return raw
        if self.use_mtproxy:
            return "mtproxy"
        return "none"

    def uses_any_proxy(self) -> bool:
        return self.effective_proxy_type() != "none"
