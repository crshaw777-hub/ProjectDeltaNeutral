"""
Configuration management module.
Loads settings from .env and validates them.
"""

import os
from typing import Optional
from dotenv import load_dotenv
from dataclasses import dataclass

# .env 파일 로드
load_dotenv()


def _env_bool(name: str, default: bool = False) -> bool:
    """Parse common boolean values from environment variables."""
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass
class GRVTConfig:
    """GRVT exchange settings"""
    api_key: str
    sub_account_id: str
    environment: str  # 'testnet' or 'prod'
    private_key: Optional[str] = None  # 선택사항
    
    @property
    def is_testnet(self) -> bool:
        return self.environment.lower() == 'testnet'


@dataclass
class PacificaConfig:
    """Pacifica exchange settings"""
    main_private_key: str
    agent_private_key: str
    is_testnet: bool


@dataclass
class NADOConfig:
    """NADO protocol settings"""
    private_key: str
    subaccount_name: str
    is_testnet: bool


@dataclass
class BotConfig:
    """Bot strategy settings"""
    trading_pair: str
    capital_usdc: float
    leverage: int
    target_daily_volume: float
    check_interval_seconds: int
    max_position_size: float
    stop_loss_percent: float
    rebalance_threshold: float
    log_level: str
    disable_tick_collection: bool = False


@dataclass
class LighterConfig:
    """Lighter exchange settings"""
    wallet_private_key: Optional[str]
    api_private_key: Optional[str]
    account_index: Optional[int]
    orderbook_id: int
    is_testnet: bool
    api_key_index: Optional[int] = 0
    rpc_url: str = "https://arb1.arbitrum.io/rpc"


@dataclass
class Config:
    """Aggregate configuration"""
    grvt: GRVTConfig
    pacifica: PacificaConfig
    nado: NADOConfig
    lighter: LighterConfig
    bot: BotConfig
    telegram_bot_token: Optional[str] = None
    telegram_chat_id: Optional[str] = None


def load_config() -> Config:
    """
    Load configuration from environment variables and validate.

    Returns:
        Config: configuration object

    Raises:
        ValueError: if required settings are missing
    """
    
    # GRVT settings
    grvt_api_key = os.getenv('GRVT_API_KEY')
    grvt_sub_account_id = os.getenv('GRVT_SUB_ACCOUNT_ID')
    grvt_env = os.getenv('GRVT_ENVIRONMENT', 'testnet')
    grvt_private_key = os.getenv('GRVT_PRIVATE_KEY')  # optional
    
    if not grvt_api_key or not grvt_sub_account_id:
        raise ValueError("Please set GRVT_API_KEY and GRVT_SUB_ACCOUNT_ID in your .env file")
    
    grvt_config = GRVTConfig(
        api_key=grvt_api_key,
        sub_account_id=grvt_sub_account_id,
        environment=grvt_env,
        private_key=grvt_private_key
    )
    
    # Pacifica settings
    pac_main_key = os.getenv('PACIFICA_MAIN_PRIVATE_KEY')
    pac_agent_key = os.getenv('PACIFICA_AGENT_PRIVATE_KEY')
    pac_testnet = _env_bool('PACIFICA_TESTNET')
    
    if not pac_main_key or not pac_agent_key:
        raise ValueError("Please set PACIFICA_MAIN_PRIVATE_KEY and PACIFICA_AGENT_PRIVATE_KEY in your .env file")
    
    pacifica_config = PacificaConfig(
        main_private_key=pac_main_key,
        agent_private_key=pac_agent_key,
        is_testnet=pac_testnet
    )
    
    # NADO settings
    nado_testnet = _env_bool('NADO_TESTNET')
    nado_key = os.getenv('NADO_TESTNET_PRIVATE_KEY') if nado_testnet else os.getenv('NADO_PRIVATE_KEY')
    if not nado_key:
        nado_key = os.getenv('NADO_PRIVATE_KEY', '')
    nado_sub = os.getenv('NADO_SUBACCOUNT_NAME', 'default')
    
    nado_config = NADOConfig(
        private_key=nado_key,
        subaccount_name=nado_sub,
        is_testnet=nado_testnet
    )

    # Lighter settings
    lighter_testnet = _env_bool('LIGHTER_TESTNET')
    prefix = 'LIGHTER_TESTNET_' if lighter_testnet else 'LIGHTER_'

    lighter_wallet_private_key = os.getenv(f'{prefix}WALLET_PRIVATE_KEY') or os.getenv('LIGHTER_WALLET_PRIVATE_KEY')
    lighter_api_private_key = os.getenv(f'{prefix}API_PRIVATE_KEY') or os.getenv('LIGHTER_API_PRIVATE_KEY')

    lighter_idx = os.getenv(f'{prefix}ACCOUNT_INDEX') or os.getenv('LIGHTER_ACCOUNT_INDEX')
    lighter_ob_id = os.getenv('LIGHTER_ORDERBOOK_ID', '4') # Default 4 (BTC)
    lighter_api_idx = os.getenv(f'{prefix}API_KEY_INDEX') or os.getenv('LIGHTER_API_KEY_INDEX', '0')
    
    default_rpc = "https://sepolia-rollup.arbitrum.io/rpc" if lighter_testnet else "https://arb1.arbitrum.io/rpc"
    lighter_rpc = os.getenv(f'{prefix}RPC_URL') or os.getenv('LIGHTER_RPC_URL', default_rpc)

    # print(f'{lighter_key} {lighter_idx} {lighter_api_idx} ' )
    
    lighter_config = LighterConfig(
        wallet_private_key=lighter_wallet_private_key,
        api_private_key=lighter_api_private_key,
        account_index=int(lighter_idx) if lighter_idx else None,
        orderbook_id=int(lighter_ob_id),
        api_key_index=int(lighter_api_idx) if lighter_api_idx else 0,
        is_testnet=lighter_testnet,
        rpc_url=lighter_rpc
    )

    # Bot settings
    bot_config = BotConfig(
        trading_pair=os.getenv('TRADING_PAIR', 'BTC'),
        capital_usdc=float(os.getenv('CAPITAL_USDC', '100')),
        leverage=int(os.getenv('LEVERAGE', '1')),
        target_daily_volume=float(os.getenv('TARGET_DAILY_VOLUME', '0')),
        check_interval_seconds=int(os.getenv('CHECK_INTERVAL_SECONDS', '300')),
        max_position_size=float(os.getenv('MAX_POSITION_SIZE', '100')),
        stop_loss_percent=float(os.getenv('STOP_LOSS_PERCENT', '1')),
        rebalance_threshold=float(os.getenv('REBALANCE_THRESHOLD', '0.01')),
        log_level=os.getenv('LOG_LEVEL', 'INFO'),
        disable_tick_collection=_env_bool('DISABLE_TICK_COLLECTION')
    )
    
    return Config(
        grvt=grvt_config,
        pacifica=pacifica_config,
        nado=nado_config,
        lighter=lighter_config,
        bot=bot_config,
        telegram_bot_token=os.getenv('TELEGRAM_BOT_TOKEN'),
        telegram_chat_id=os.getenv('TELEGRAM_CHAT_ID')
    )


def validate_config(config: Config) -> None:
    """
    Validate configuration values.

    Args:
        config: configuration object to validate

    Raises:
        ValueError: if configuration is invalid
    """
    
    # Capital validation
    if config.bot.capital_usdc <= 0:
        raise ValueError("CAPITAL_USDC must be greater than 0")
    
    # Leverage validation
    if config.bot.leverage < 1 or config.bot.leverage > 50:
        raise ValueError("LEVERAGE must be between 1 and 50")
    
    # Position size validation
    position_size = config.bot.capital_usdc * config.bot.leverage
    if position_size > config.bot.max_position_size:
        raise ValueError(
            f"Position size ({position_size}) exceeds MAX_POSITION_SIZE ({config.bot.max_position_size})"
        )

    print("✅ Config validation passed")


if __name__ == "__main__":
    # Simple manual test
    try:
        config = load_config()
        validate_config(config)
        print("Config loaded successfully!")
        print(f"Trading pair: {config.bot.trading_pair}")
        print(f"Capital: ${config.bot.capital_usdc:,.2f}")
        print(f"Leverage: {config.bot.leverage}x")
        print(f"GRVT environment: {config.grvt.environment}")
        print(f"Pacifica testnet: {config.pacifica.is_testnet}")
        print(f"NADO testnet: {config.nado.is_testnet}")
    except Exception as e:
        print(f"❌ Config load failed: {e}")
