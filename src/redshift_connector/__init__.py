import logging

from redshift_connector.config import ClientProtocolVersion
from redshift_connector.core import BINARY, Connection, Cursor
from redshift_connector.error import (
    ArrayContentNotHomogenousError,
    ArrayContentNotSupportedError,
    ArrayDimensionsNotConsistentError,
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,
)
from redshift_connector.objects import (
    Binary,
    Date,
    DateFromTicks,
    Time,
    TimeFromTicks,
    Timestamp,
    TimestampFromTicks,
)
from redshift_connector.pg_types import (
    PGEnum,
    PGJson,
    PGJsonb,
    PGText,
    PGTsvector,
    PGVarchar,
)
from redshift_connector.redshift_property import RedshiftProperty
from redshift_connector.utils import (
    DriverInfo,
    make_divider_block,
    mask_secure_info_in_props,
)
from redshift_connector.utils.oids import RedshiftOID
from redshift_connector.version import __version__

globals().update(RedshiftOID.__members__)


_logger = logging.getLogger(__name__)
_logger.addHandler(logging.NullHandler())


# Copyright (c) 2007-2009, Mathieu Fenniak
# Copyright (c) The Contributors
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are
# met:
#
# * Redistributions of source code must retain the above copyright notice,
# this list of conditions and the following disclaimer.
# * Redistributions in binary form must reproduce the above copyright notice,
# this list of conditions and the following disclaimer in the documentation
# and/or other materials provided with the distribution.
# * The name of the author may not be used to endorse or promote products
# derived from this software without specific prior written permission.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
# AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
# IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
# ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
# LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
# CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
# SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
# INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
# CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
# ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
# POSSIBILITY OF SUCH DAMAGE.

__author__ = "Mathieu Fenniak"


def validate_keepalive_values(idle, interval, count):
    if idle is not None:
        if idle <= 0:
            raise ValueError("tcp_keepalive_idle must be positive")

    if interval is not None:
        if interval <= 0:
            raise ValueError("tcp_keepalive_interval must be positive")

    if count is not None:
        if count <= 0:
            raise ValueError("tcp_keepalive_count must be positive")


def connect(
    user: str | None = None,
    database: str | None = None,
    password: str | None = None,
    port: int | None = None,
    host: str | None = None,
    source_address: str | None = None,
    unix_sock: str | None = None,
    ssl: bool | None = None,
    sslmode: str | None = None,
    timeout: int | None = None,
    max_prepared_statements: int | None = None,
    tcp_keepalive: bool | None = None,
    tcp_keepalive_idle: int | None = None,
    tcp_keepalive_interval: int | None = None,
    tcp_keepalive_count: int | None = None,
    application_name: str | None = None,
    replication: str | None = None,
    db_user: str | None = None,
    preferred_role: str | None = None,
    region: str | None = None,
    cluster_identifier: str | None = None,
    auto_create: bool | None = None,
    db_groups: list[str] | None = None,
    force_lowercase: bool | None = None,
    allow_db_user_override: bool | None = None,
    client_protocol_version: int | None = None,
    database_metadata_current_db_only: bool | None = None,
    endpoint_url: str | None = None,
    numeric_to_float: bool | None = False,
    is_serverless: bool | None = False,
    serverless_acct_id: str | None = None,
    serverless_work_group: str | None = None,
) -> Connection:
    """
    Establishes a :class:`Connection` to an Amazon Redshift cluster. This function validates user input, optionally authenticates using an identity provider plugin, then constructs a :class:`Connection` object.

    Parameters
    ----------
    user : str | None
        The username to use for authentication with the Amazon Redshift cluster.
    database : str | None
        The name of the database instance to connect to.
    password : str | None
        The password to use for authentication with the Amazon Redshift cluster.
    port : int | None
        The port number of the Amazon Redshift cluster. Default value is 5439.
    host : str | None
        The hostname of the Amazon Redshift cluster.
    source_address : str | None
    unix_sock : str | None
    ssl : bool | None
        Is SSL enabled. Default value is ``True``. SSL must be enabled when authenticating using IAM.
    sslmode : str | None
        The security of the connection to the Amazon Redshift cluster. 'verify-ca' and 'verify-full' are supported.
    timeout : int | None
        The number of seconds before the connection to the server will timeout. By default there is no timeout.
    max_prepared_statements : int | None
    tcp_keepalive : bool | None
        A boolean specifying whether the driver uses TCP keepalives to prevent connections from timing out. Defaults to ``True``.
    tcp_keepalive_idle : int | None
        Time (in seconds) before sending keepalive probes. Defaults to None (system default).
    tcp_keepalive_interval : int | None
        Time (in seconds) between keepalive probes. Defaults to None (system default).
    tcp_keepalive_count : int | None
        Number of failed probes before connection is considered dead. Defaults to None (system default).
    application_name : str | None
        Sets the application name. The default value is None.
    replication : str | None
        Used to run in `streaming replication mode <https://www.postgresql.org/docs/12/protocol-replication.html>`_.
    idp_host : str | None
        The hostname of the IdP.
    db_user : str | None
        The user ID to use with Amazon Redshift
    preferred_role : str | None
        The IAM role preferred for the current connection.
    region : str | None
        The AWS region where the Amazon Redshift cluster is located.
    cluster_identifier : str | None
        The cluster identifier of the Amazon Redshift cluster.
    auto_create : bool | None
        Indicates whether the user should be created if they do not exist. Default value is `False`.
    db_groups : List[str] | None
        A list of existing database group names that the `db_user` joins for the current session.
    force_lowercase : bool | None
    allow_db_user_override : bool | None
        Specifies if the driver uses the `db_user` value from the SAML assertion. TDefault value is `False`.
    client_protocol_version : int | None
         The requested server protocol version. The default value is 2 representing `BINARY`. If the requested server protocol cannot be satisfied a warning will be displayed to the user and the driver will default to the highest supported protocol. See `ClientProtocolVersion` for more details.
    database_metadata_current_db_only : bool | None
        Is `datashare <https://docs.aws.amazon.com/redshift/latest/dg/datashare-overview.html>`_ disabled. Default value is True, implying datasharing will not be used.
    endpoint_url: str | None
        The Amazon Redshift endpoint url. This option is only used by AWS internal teams.
    numeric_to_float: str | None
        Specifies if NUMERIC datatype values will be converted from ``decimal.Decimal`` to ``float``. By default NUMERIC values are received as ``decimal.Decimal``.
    is_serverless: bool | None
        Redshift end-point is serverless or provisional. Default value false.
    serverless_acct_id: str | None
        The account ID of the serverless. Default value None
    serverless_work_group: str | None
        The name of work group for serverless end point. Default value None.
    Returns
    -------
    A Connection object associated with the specified Amazon Redshift cluster: :class:`Connection`
    """
    info = RedshiftProperty()
    info.put("allow_db_user_override", allow_db_user_override)
    info.put("application_name", application_name)
    info.put("auto_create", auto_create)
    info.put("client_protocol_version", client_protocol_version)
    info.put("cluster_identifier", cluster_identifier)
    info.put("database_metadata_current_db_only", database_metadata_current_db_only)
    info.put("db_groups", db_groups)
    info.put("db_name", database)
    info.put("db_user", db_user)
    info.put("endpoint_url", endpoint_url)
    info.put("force_lowercase", force_lowercase)
    info.put("host", host)
    info.put("is_serverless", is_serverless)
    info.put("max_prepared_statements", max_prepared_statements)
    info.put("numeric_to_float", numeric_to_float)
    info.put("password", password)
    info.put("port", port)
    info.put("preferred_role", preferred_role)
    info.put("region", region)
    info.put("replication", replication)
    info.put("serverless_acct_id", serverless_acct_id)
    info.put("serverless_work_group", serverless_work_group)
    info.put("source_address", source_address)
    info.put("ssl", ssl)
    info.put("sslmode", sslmode)
    info.put("tcp_keepalive", tcp_keepalive)
    info.put("tcp_keepalive_idle", tcp_keepalive_idle)
    info.put("tcp_keepalive_interval", tcp_keepalive_interval)
    info.put("tcp_keepalive_count", tcp_keepalive_count)
    info.put("timeout", timeout)
    info.put("unix_sock", unix_sock)
    info.put("user_name", user)

    _logger.debug(make_divider_block())
    _logger.debug("User provided connection arguments")
    _logger.debug(make_divider_block())
    _logger.debug(mask_secure_info_in_props(info).__str__())
    _logger.debug(make_divider_block())

    if info.client_protocol_version not in ClientProtocolVersion.list():
        raise InterfaceError(
            "Invalid connection property setting. client_protocol_version must be in: {}".format(
                ClientProtocolVersion.list()
            )
        )

    if info.tcp_keepalive:
        try:
            validate_keepalive_values(
                info.tcp_keepalive_idle,
                info.tcp_keepalive_interval,
                info.tcp_keepalive_count,
            )
        except ValueError as e:
            raise InterfaceError(str(e))

    _logger.debug(make_divider_block())
    _logger.debug(
        "Connection arguments following validation and IAM auth (if applicable)"
    )
    _logger.debug(make_divider_block())
    _logger.debug(mask_secure_info_in_props(info))
    _logger.debug(make_divider_block())

    return Connection(
        user=info.user_name,
        host=info.host,
        database=info.db_name,
        port=info.port,
        password=info.password,
        source_address=info.source_address,
        unix_sock=info.unix_sock,
        ssl=info.ssl,
        sslmode=info.sslmode,
        timeout=info.timeout,
        max_prepared_statements=info.max_prepared_statements,
        tcp_keepalive=info.tcp_keepalive,
        tcp_keepalive_idle=info.tcp_keepalive_idle,
        tcp_keepalive_interval=info.tcp_keepalive_interval,
        tcp_keepalive_count=info.tcp_keepalive_count,
        application_name=info.application_name,
        replication=info.replication,
        client_protocol_version=info.client_protocol_version,
        database_metadata_current_db_only=info.database_metadata_current_db_only,
        numeric_to_float=info.numeric_to_float,
    )


apilevel: str = "2.0"
"""The DBAPI level supported, currently "2.0".

This property is part of the `DBAPI 2.0 specification
<http://www.python.org/dev/peps/pep-0249/>`_.
"""

threadsafety: int = 1
"""Integer constant stating the level of thread safety the DBAPI interface
supports. This DBAPI module supports sharing of the module only. Connections
and cursors my not be shared between threads.

This property is part of the `DBAPI 2.0 specification
<http://www.python.org/dev/peps/pep-0249/>`_.
"""

paramstyle: str = "format"
"""
String property stating the type of parameter marker formatting expected by the interface; This value defaults to "format", in which parameters are marked in this format "WHERE name=%s"
"""

redshift_oids = [d.name for d in RedshiftOID]

__all__ = [
    "Warning",
    "DataError",
    "DatabaseError",
    "connect",
    "InterfaceError",
    "ProgrammingError",
    "Error",
    "OperationalError",
    "IntegrityError",
    "InternalError",
    "NotSupportedError",
    "ArrayContentNotHomogenousError",
    "ArrayDimensionsNotConsistentError",
    "ArrayContentNotSupportedError",
    "Connection",
    "Cursor",
    "Binary",
    "Date",
    "DateFromTicks",
    "Time",
    "TimeFromTicks",
    "Timestamp",
    "TimestampFromTicks",
    "BINARY",
    "PGEnum",
    "PGJson",
    "PGJsonb",
    "PGTsvector",
    "PGText",
    "PGVarchar",
    "DriverInfo",
    "__version__",
] + redshift_oids
