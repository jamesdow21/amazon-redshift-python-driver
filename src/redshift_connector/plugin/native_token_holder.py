from datetime import datetime, UTC


class NativeTokenHolder:
    """
    Holds Redshift Native authentication credentials.
    """

    def __init__(self, access_token: str, expiration: datetime | None):
        self.access_token = access_token
        self.expiration = expiration
        self.refresh: bool = False  # True means newly added, false means from cache

    def is_expired(self: "NativeTokenHolder") -> bool:
        """
        Returns boolean value indicating if the Redshift native authentication credentials have expired.
        """
        return self.expiration is None or (self.expiration < datetime.now(UTC))
