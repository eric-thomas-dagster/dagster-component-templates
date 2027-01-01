"""SMTP Resource component."""
from typing import Any, Dict, List, Optional, Tuple

import dagster as dg
from pydantic import Field


class SMTPResource(dg.ConfigurableResource):
    """Provides an smtplib connection factory. `username`/`password` are optional --
    when both are unset, connects without calling `.login()` (a local relay/sandbox
    SMTP server that needs no auth). Setting only one of the two is a misconfiguration
    and raises at send time."""

    host: str
    port: int = 587
    username: Optional[str] = None
    password: Optional[str] = None
    use_tls: bool = True

    def send_email(
        self,
        to: str,
        subject: str,
        body: str = "",
        from_addr: str = "",
        cc: Optional[List[str]] = None,
        bcc: Optional[List[str]] = None,
        html_body: Optional[str] = None,
        reply_to: Optional[str] = None,
        attachments: Optional[List[Tuple[str, bytes, str]]] = None,
        custom_headers: Optional[Dict[str, str]] = None,
        mime_subtype: Optional[str] = None,
        timeout_seconds: int = 30,
    ) -> None:
        """Send one email. `to` accepts a single address or a comma-separated list.
        `body` defaults to an empty string so an HTML-only email (`html_body` set, no plain-text
        part) can be sent without a caller having to pass a dummy body string themselves --
        `msg.set_content("")` still produces a valid empty plain-text alternative part.
        `attachments` is a list of (filename, content_bytes, mime_type) tuples, e.g.
        ("report.csv", b"a,b\\n1,2", "text/csv"). `bcc` recipients get the message (they're
        passed to send_message's own to_addrs) but are never added as a header, same as any
        real BCC. `custom_headers` sets arbitrary extra headers (e.g. Reply-To overrides,
        X-Priority, tracking headers) -- set after the standard headers so a custom header can
        override Reply-To/Cc if both are given. `mime_subtype` overrides the top-level
        multipart Content-Type subtype `EmailMessage` auto-infers (e.g. 'alternative' once
        html_body is set, 'mixed' once attachments are added) -- set it to 'related' for an
        HTML email embedding inline images via Content-ID references, matching Airflow's SMTP
        hook's own mime_subtype parameter. Only valid once html_body or attachments make the
        message multipart in the first place; raises ValueError otherwise."""
        import smtplib
        from email.message import EmailMessage

        if bool(self.username) != bool(self.password):
            raise ValueError(
                "smtp_resource: set both username and password to authenticate, or neither to "
                "connect without a login -- got only one of the two."
            )

        msg = EmailMessage()
        msg["Subject"] = subject
        msg["From"] = from_addr or self.username or ""
        msg["To"] = to
        if cc:
            msg["Cc"] = ", ".join(cc)
        if reply_to:
            msg["Reply-To"] = reply_to
        for header_name, header_value in (custom_headers or {}).items():
            if header_name in msg:
                del msg[header_name]
            msg[header_name] = header_value
        msg.set_content(body)
        if html_body:
            msg.add_alternative(html_body, subtype="html")
        for filename, content, mime_type in attachments or []:
            maintype, _, subtype = (mime_type or "application/octet-stream").partition("/")
            msg.add_attachment(
                content, maintype=maintype or "application", subtype=subtype or "octet-stream", filename=filename,
            )

        if mime_subtype is not None:
            if not msg.is_multipart():
                raise ValueError(
                    "smtp_resource: mime_subtype requires html_body or attachments to produce "
                    "a multipart message -- got a plain single-part message."
                )
            msg.set_type(f"multipart/{mime_subtype}")

        recipients = [a.strip() for a in to.split(",") if a.strip()] + list(cc or []) + list(bcc or [])
        over_ssl = self.port == 465  # this port speaks SSL from the first byte; STARTTLS never answers there
        with (smtplib.SMTP_SSL if over_ssl else smtplib.SMTP)(self.host, self.port, timeout=timeout_seconds) as server:
            if self.use_tls and not over_ssl:
                server.starttls()
            if self.username and self.password:
                server.login(self.username, self.password)
            server.send_message(msg, from_addr=from_addr or self.username or "", to_addrs=recipients)


class SMTPResourceComponent(dg.Component, dg.Model, dg.Resolvable):
    """Register an SMTP resource for sending emails from other components."""

    resource_key: str = Field(default="smtp_resource", description="Key used to register this resource. Other components reference it via resource_key.")
    host: Optional[str] = Field(default=None, description="SMTP server host, e.g. 'smtp.gmail.com'.")
    port: int = Field(default=587, description="SMTP port (587 for STARTTLS, 465 for SSL, 25 for plain)")
    username: Optional[str] = Field(default=None, description="SMTP username / sender email address. Omit along with password_env_var to connect without a login.")
    password_env_var: Optional[str] = Field(default=None, description="Environment variable holding the SMTP password. Omit along with username to connect without a login.", json_schema_extra={"ui:widget": "env_var"})
    use_tls: bool = Field(default=True, description="Enable STARTTLS encryption")

    @classmethod
    def get_form_config(cls):
        from dagster.components.resolved.form_config import ComponentFormConfig
        return ComponentFormConfig(label='SMTP Resource', editable=True)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        host = self.host
        port = self.port
        username = self.username
        password: Optional[Any] = dg.EnvVar(self.password_env_var) if self.password_env_var else None
        if not host:
            raise ValueError("Set 'host'.")

        resource = SMTPResource(
            host=host,
            port=port,
            username=username,
            password=password,
            use_tls=self.use_tls,
        )
        return dg.Definitions(resources={self.resource_key: resource})
