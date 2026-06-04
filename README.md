# Delta-Neutral Arbitrage Bot Framework

This repository contains the HFT infrastructure, asynchronous exchange connectors, and TimescaleDB data pipeline for a delta-neutral arbitrage bot.

It acts as a **reference implementation** for crypto quant developers building robust execution environments that span both centralized and decentralized exchanges (CEX/DEX).

## Features

- **Async Multi-Exchange WebSocket Integration**: Unified Fire-and-Update order lifecycle management across NADO, Lighter, Pacifica, and GRVT.
- **TimescaleDB Pipeline**: High-resolution tick data collection, cycle accounting, and `execution_snapshots` for slippage attribution.
- **Safety Invariants**: Built-in order-path gates (no automatic rollbacks on ambiguous fills, preflight BBO freshness checks) to prevent financial loss under concurrency or network errors.
- **Live Dashboard**: PyQt6-based real-time orderbook, spread monitoring, and execution quality UI.

## Architecture

The bot runs as two isolated processes to avoid SDK dependency conflicts:

- **Main process** (`venv`): Exchange connectors, strategy engine, dashboard, and DB pipeline. Communicates with the NADO worker via Redis pub/sub IPC.
- **NADO worker** (`venv_nado`): Dedicated process for the NADO protocol SDK. Handles WebSocket market data and order execution, publishing results back to Redis.

`runtime_boundary_guard.py` enforces this boundary at startup via AST-based analysis, preventing accidental SDK cross-contamination between the two environments.

## Prerequisites

- Python 3.12+
- [TimescaleDB](https://docs.timescale.com/self-hosted/latest/install/) (PostgreSQL with TimescaleDB extension)
- Redis

## Getting Started

1. Clone the repository
2. Create two virtual environments and install dependencies:
   ```bash
   python -m venv venv && venv/bin/pip install -r requirements.txt
   python -m venv venv_nado && venv_nado/bin/pip install -r requirements_nado.txt
   ```
3. Initialize the database schema:
   ```bash
   venv/bin/python init_timescale.py
   ```
4. Configure API keys in a `.env` file — see `config.py` for the full list of required variables
5. Implement your strategy by subclassing `DeltaNeutralStrategy` in `strategy_base.py`
6. Start the NADO worker, then launch the bot:
   ```bash
   venv_nado/bin/python nado_worker.py
   venv/bin/python main_bot.py        # CLI mode
   venv/bin/python ui_dashboard.py    # GUI mode
   ```
