"""
Strategy Base Interface
=======================
This module defines the abstract interface, shared state enums, and
configuration placeholders for delta-neutral trading strategies.

The proprietary reference implementation is not included in this public
release. This file provides the interface contract that any strategy
implementation must fulfill to work with main_bot.py and ui_dashboard.py.
"""

import enum
from abc import ABC, abstractmethod
from typing import Dict, List, Tuple


class BotState(enum.Enum):
    """Bot lifecycle states."""
    IDLE      = "IDLE"
    ENTERING  = "ENTERING"
    HOLDING   = "HOLDING"
    EXITING   = "EXITING"
    EMERGENCY = "EMERGENCY"


# Placeholder constants for public release
TRADEABLE_PAIRS: List[Tuple[str, str]] = []
TRADEABLE_COINS: List[str] = []
MIN_ENTRY_SPREAD: Dict[Tuple[str, str], float] = {}
ENTRY_CONFIRM_TICKS: int = 4


class DeltaNeutralStrategy(ABC):
    """
    Abstract base class for delta-neutral arbitrage trading strategies.
    Implement this class to define your own proprietary strategy.
    """

    @abstractmethod
    def run_one_cycle(self) -> None:
        pass

    @abstractmethod
    def start_websockets(self) -> None:
        pass

    @abstractmethod
    def stop_websockets(self, reason: str = "manual") -> None:
        pass

    @abstractmethod
    async def _recover_state_on_startup(self) -> None:
        pass

    @abstractmethod
    def do_exit(self, reason: str) -> None:
        pass

    @abstractmethod
    def print_status(self) -> None:
        pass

    @property
    @abstractmethod
    def state(self) -> BotState:
        pass

    @property
    @abstractmethod
    def config(self):
        pass
