from datetime import timedelta

from redshift_connector.config import max_int4, max_int8, min_int4, min_int8


class Interval:
    """An Interval represents a measurement of time.  In Amazon Redshift, an
    interval is defined in the measure of months, days, and microseconds; as
    such, the interval type represents the same information.

    Note that values of the :attr:`microseconds`, :attr:`days` and
    :attr:`months` properties are independently measured and cannot be
    converted to each other.  A month may be 28, 29, 30, or 31 days, and a day
    may occasionally be lengthened slightly by a leap second.

    .. attribute:: microseconds

        Measure of microseconds in the interval.

        The microseconds value is constrained to fit into a signed 64-bit
        integer.  Any attempt to set a value too large or too small will result
        in an OverflowError being raised.

    .. attribute:: days

        Measure of days in the interval.

        The days value is constrained to fit into a signed 32-bit integer.
        Any attempt to set a value too large or too small will result in an
        OverflowError being raised.

    .. attribute:: months

        Measure of months in the interval.

        The months value is constrained to fit into a signed 32-bit integer.
        Any attempt to set a value too large or too small will result in an
        OverflowError being raised.
    """

    def __init__(self, microseconds: int = 0, days: int = 0, months: int = 0) -> None:
        self._microseconds = microseconds
        self._days = days
        self._months = months

    @property
    def microseconds(self) -> int:
        return self._microseconds

    @microseconds.setter
    def _setMicroseconds(self, value: int) -> None:
        if not isinstance(value, int):
            raise TypeError("microseconds must be an integer type")
        elif not (min_int8 <= value < max_int8):
            raise OverflowError(
                "microseconds must be representable as a 64-bit integer"
            )
        else:
            self._microseconds = value

    @property
    def days(self) -> int:
        return self._days

    @days.setter
    def _setDays(self, value: int) -> None:
        if not isinstance(value, int):
            raise TypeError("days must be an integer type")
        elif not (min_int4 <= value < max_int4):
            raise OverflowError("days must be representable as a 32-bit integer")
        else:
            self._days = value

    @property
    def months(self) -> int:
        return self._months

    @months.setter
    def _setMonths(self, value: int) -> None:
        if not isinstance(value, int):
            raise TypeError("months must be an integer type")
        elif not (min_int4 <= value < max_int4):
            raise OverflowError("months must be representable as a 32-bit integer")
        else:
            self._months = value

    def __repr__(self) -> str:
        return f"Interval(months={self.months}, days={self.days}, microseconds={self.microseconds})"

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, Interval)
            and self.months == other.months
            and self.days == other.days
            and self.microseconds == other.microseconds
        )

    def total_seconds(self) -> float:
        """Total seconds in the Interval, excluding month field."""
        return ((self.days * 86400) * 10**6 + self.microseconds) / 10**6


class IntervalYearToMonth(Interval):
    """An Interval Year To Month represents a measurement of time of the order
    of a few months and years. Note the difference with Interval which can
    represent any length of time. Since this class only represents an interval
    of the order of months, we just use the :attr:`months`, the other inherited
    attributes must be set to 0 at all times.

    Note that 1year = 12months.
    """

    def __init__(
        self,
        months: int = 0,
        year_month: tuple[int, int] | None = None,
    ) -> None:
        if year_month is not None:
            year, month = year_month
            self._months = year * 12 + month
        else:
            self._months = months

    @property
    def microseconds(self) -> int:
        return 0

    @property
    def days(self) -> int:
        return 0

    @property
    def year_month(self) -> tuple[int, int]:
        years = int(self.months / 12)
        months = self.months - 12 * years
        return (years, months)

    def __repr__(self) -> str:
        return f"IntervalYearToMonth(months={self.months})"

    def __eq__(self, other: object) -> bool:
        return (
            other is not None
            and isinstance(other, IntervalYearToMonth)
            and self.months == other.months
        )


class IntervalDayToSecond(Interval):
    """An Interval Day To Second represents a measurement of time of the order
    of a few microseconds. Note the difference with Interval which can
    represent any length of time. Since this class only represents an interval
    of the order of microsecodns, we just use the :attr:`microseconds`, the other
    inherited attributes must be set to 0 at all times.

    Note that 1day = 24 * 3600 * 1000000 microseconds.
    """
    def __init__(
        self,
        microseconds: int = 0,
        timedelta: timedelta | None = None,
    ) -> None:
        self._microseconds = int(timedelta.total_seconds() * 1_000_000) if timedelta is not None else microseconds


    @property
    def days(self) -> int:
        return 0

    @property
    def months(self) -> int:
        return 0

    def __repr__(self) -> str:
        return f"IntervalDayToSecond(microseconds={self.microseconds})"

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, IntervalDayToSecond)
            and self.microseconds == other.microseconds
        )

    @property
    def timedelta(self) -> timedelta:
        return timedelta(microseconds=self.microseconds)
